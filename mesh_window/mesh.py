"""Sidecar injection ownership, proxy rollout, and joint readiness decisions."""

import json
import sqlite3
from dataclasses import dataclass

from .execution import (
    ContractError,
    ContractExecutor,
    build_contract,
)
from .solver import solve


class MeshError(ContractError):
    """All mesh/contract validation failures share this exception type."""


@dataclass(frozen=True)
class EndpointDecision:
    workload: str
    pod_uid: str
    status: str
    reason: str
    proxy_generation: int


class MeshBook:
    def __init__(self, db: sqlite3.Connection):
        self.db = db
        self.db.executescript("""
        CREATE TABLE IF NOT EXISTS injection_contracts (
          namespace TEXT NOT NULL, version INTEGER NOT NULL,
          enabled INTEGER NOT NULL, required_protocols TEXT NOT NULL,
          security_context TEXT NOT NULL, PRIMARY KEY(namespace,version));
        CREATE TABLE IF NOT EXISTS pod_templates (
          workload TEXT NOT NULL, version INTEGER NOT NULL,
          namespace TEXT NOT NULL, manual_proxy INTEGER NOT NULL,
          auto_inject INTEGER NOT NULL, security_context TEXT NOT NULL,
          status TEXT NOT NULL, reason TEXT NOT NULL,
          PRIMARY KEY(workload,version));
        CREATE TABLE IF NOT EXISTS proxy_releases (
          release_id TEXT NOT NULL, generation INTEGER NOT NULL,
          protocols TEXT NOT NULL, previous_generation INTEGER,
          status TEXT NOT NULL, reason TEXT NOT NULL,
          PRIMARY KEY(release_id,generation));
        CREATE TABLE IF NOT EXISTS pod_proxy_receipts (
          pod_uid TEXT NOT NULL, generation INTEGER NOT NULL,
          workload TEXT NOT NULL, release_id TEXT NOT NULL,
          installed INTEGER NOT NULL, handshaken INTEGER NOT NULL,
          PRIMARY KEY(pod_uid,generation));
        CREATE TABLE IF NOT EXISTS readiness_evidence (
          pod_uid TEXT NOT NULL, sequence INTEGER NOT NULL,
          app_ready INTEGER NOT NULL, proxy_ready INTEGER NOT NULL,
          draining INTEGER NOT NULL, at_time INTEGER NOT NULL,
          PRIMARY KEY(pod_uid,sequence));
        CREATE TABLE IF NOT EXISTS endpoint_decisions (
          pod_uid TEXT NOT NULL, sequence INTEGER NOT NULL,
          workload TEXT NOT NULL, proxy_generation INTEGER NOT NULL,
          status TEXT NOT NULL, reason TEXT NOT NULL,
          PRIMARY KEY(pod_uid,sequence));
        CREATE TABLE IF NOT EXISTS synthetic_cost_profiles (
          pod_uid TEXT NOT NULL, generation INTEGER NOT NULL,
          request_id TEXT NOT NULL, stage_index INTEGER NOT NULL,
          bound INTEGER NOT NULL,
          PRIMARY KEY(pod_uid,generation,request_id,stage_index));
        CREATE TABLE IF NOT EXISTS resource_contracts (
          contract_id TEXT NOT NULL, version INTEGER NOT NULL,
          horizon INTEGER NOT NULL, spec TEXT NOT NULL,
          admitted INTEGER NOT NULL, reason TEXT NOT NULL,
          PRIMARY KEY(contract_id,version));
        CREATE TABLE IF NOT EXISTS resource_guarantees (
          pod_uid TEXT NOT NULL, generation INTEGER NOT NULL,
          contract_id TEXT NOT NULL, contract_version INTEGER NOT NULL,
          mode TEXT NOT NULL, active INTEGER NOT NULL, reason TEXT NOT NULL,
          PRIMARY KEY(pod_uid,generation,contract_id,contract_version));
        CREATE TABLE IF NOT EXISTS execution_runtimes (
          pod_uid TEXT NOT NULL, generation INTEGER NOT NULL,
          contract_id TEXT NOT NULL, contract_version INTEGER NOT NULL,
          state TEXT NOT NULL,
          PRIMARY KEY(pod_uid,generation,contract_id,contract_version));
        CREATE TABLE IF NOT EXISTS execution_ticks (
          pod_uid TEXT NOT NULL, generation INTEGER NOT NULL,
          contract_id TEXT NOT NULL, contract_version INTEGER NOT NULL,
          slot INTEGER NOT NULL, runner TEXT, completed TEXT NOT NULL,
          observed TEXT NOT NULL, belief TEXT NOT NULL,
          PRIMARY KEY(pod_uid,generation,contract_id,contract_version,slot));
        CREATE TABLE IF NOT EXISTS execution_receipts (
          pod_uid TEXT NOT NULL, generation INTEGER NOT NULL,
          contract_id TEXT NOT NULL, contract_version INTEGER NOT NULL,
          request_id TEXT NOT NULL, stage_index INTEGER NOT NULL,
          completed_at_slot INTEGER NOT NULL,
          PRIMARY KEY(pod_uid,generation,contract_id,contract_version,request_id,stage_index));
        CREATE TABLE IF NOT EXISTS rejected_arrivals (
          id INTEGER PRIMARY KEY AUTOINCREMENT,
          pod_uid TEXT NOT NULL, generation INTEGER NOT NULL,
          contract_id TEXT NOT NULL, contract_version INTEGER NOT NULL,
          slot INTEGER NOT NULL, request_id TEXT NOT NULL, reason TEXT NOT NULL);
        """)

    def contract(self, namespace: str, version: int, enabled: bool,
                 protocols: set[str], security_context: str):
        if version < 1:
            raise MeshError('contract version must be positive')
        previous = self.db.execute('SELECT MAX(version) FROM injection_contracts WHERE namespace=?',
                                   (namespace,)).fetchone()[0] or 0
        if version < previous:
            raise MeshError('contract version regressed')
        old = self.db.execute('SELECT * FROM injection_contracts WHERE namespace=? AND version=?',
                              (namespace, version)).fetchone()
        data = (int(enabled), json.dumps(sorted(protocols)), security_context)
        if old:
            if (old['enabled'], old['required_protocols'], old['security_context']) != data:
                raise MeshError('contract changed at same version')
            return
        with self.db:
            self.db.execute('INSERT INTO injection_contracts VALUES (?,?,?,?,?)',
                            (namespace, version, *data))

    def template(self, workload: str, version: int, namespace: str,
                 manual_proxy: bool, auto_inject: bool, security_context: str) -> str:
        newest=self.db.execute('SELECT MAX(version) FROM pod_templates WHERE workload=?',(workload,)).fetchone()[0] or 0
        if version<newest:raise MeshError('late template version cannot replace current owner')
        contract = self.db.execute('''SELECT * FROM injection_contracts WHERE namespace=?
            ORDER BY version DESC LIMIT 1''', (namespace,)).fetchone()
        if not contract or not contract['enabled']:
            status, reason = 'excluded', 'namespace has no enabled injection contract'
        elif manual_proxy and auto_inject:
            status, reason = 'rejected', 'manual proxy conflicts with automatic injection'
        elif security_context != contract['security_context']:
            status, reason = 'rejected', 'proxy security context incompatible with Pod'
        elif not manual_proxy and not auto_inject:
            status, reason = 'excluded', 'template opts out of proxy ownership'
        else:
            status, reason = 'accepted', 'single owner matches injection contract'
        existing = self.db.execute('SELECT * FROM pod_templates WHERE workload=? AND version=?',
                                   (workload, version)).fetchone()
        if existing:
            if existing['status'] != status or existing['reason'] != reason:
                raise MeshError('template version changed under new contract')
            return status
        with self.db:
            self.db.execute('INSERT INTO pod_templates VALUES (?,?,?,?,?,?,?,?)',
                            (workload, version, namespace, int(manual_proxy), int(auto_inject),
                             security_context, status, reason))
        return status

    def release(self, release_id: str, generation: int, protocols: set[str],
                previous_generation: int | None, namespace: str) -> str:
        existing=self.db.execute('SELECT * FROM proxy_releases WHERE release_id=? AND generation=?',
                                 (release_id,generation)).fetchone()
        if existing:
            if (set(json.loads(existing['protocols'])),existing['previous_generation'])!=(protocols,previous_generation):
                raise MeshError('proxy generation reused with conflicting release')
            return existing['status']
        contract = self.db.execute('''SELECT * FROM injection_contracts WHERE namespace=?
            ORDER BY version DESC LIMIT 1''', (namespace,)).fetchone()
        if not contract:
            raise MeshError('injection contract missing')
        if not contract['enabled']:
            raise MeshError('disabled namespace cannot start proxy rollout')
        prior = self.db.execute('''SELECT MAX(generation) FROM proxy_releases WHERE release_id=?''',
                                (release_id,)).fetchone()[0]
        if prior is not None and previous_generation != prior:
            raise MeshError('release does not link to prior proxy generation')
        if prior is not None:
            predecessor=self.db.execute('SELECT status FROM proxy_releases WHERE release_id=? AND generation=?',(release_id,prior)).fetchone()
            if predecessor['status']!='compatible':raise MeshError('predecessor is not compatible')
        if prior is None and previous_generation is not None:
            raise MeshError('initial proxy release has no predecessor')
        if generation <= (prior or 0):
            raise MeshError('proxy generation must advance')
        required = set(json.loads(contract['required_protocols']))
        status = 'compatible' if required <= protocols else 'rejected'
        reason = 'all required protocols supported' if status == 'compatible' else 'proxy lacks required protocol'
        with self.db:
            self.db.execute('INSERT INTO proxy_releases VALUES (?,?,?,?,?,?)',
                            (release_id, generation, json.dumps(sorted(protocols)),
                             previous_generation, status, reason))
        return status

    def receipt(self, pod_uid: str, workload: str, release_id: str, generation: int,
                installed: bool, handshaken: bool):
        release = self.db.execute('SELECT * FROM proxy_releases WHERE release_id=? AND generation=?',
                                  (release_id, generation)).fetchone()
        template = self.db.execute('''SELECT * FROM pod_templates WHERE workload=?
            ORDER BY version DESC LIMIT 1''', (workload,)).fetchone()
        if not release or release['status'] != 'compatible' or not template or template['status'] != 'accepted':
            raise MeshError('proxy or template not eligible for instance')
        old = self.db.execute('SELECT * FROM pod_proxy_receipts WHERE pod_uid=? AND generation=?',
                              (pod_uid, generation)).fetchone()
        if old and (old['workload'] != workload or old['release_id'] != release_id):
            raise MeshError('Pod UID reused for another proxy receipt')
        with self.db:
            self.db.execute('''INSERT INTO pod_proxy_receipts VALUES (?,?,?,?,?,?)
                ON CONFLICT(pod_uid,generation) DO UPDATE SET
                installed=excluded.installed,handshaken=excluded.handshaken''',
                (pod_uid, generation, workload, release_id, int(installed), int(handshaken)))

    def readiness(self, pod_uid: str, app_ready: bool, proxy_ready: bool,
                  draining: bool, at_time: int) -> EndpointDecision:
        last=self.db.execute('SELECT * FROM readiness_evidence WHERE pod_uid=? ORDER BY sequence DESC LIMIT 1',(pod_uid,)).fetchone()
        if last and at_time<=last['at_time']:
            if (at_time, int(app_ready),int(proxy_ready),int(draining))==(last['at_time'],last['app_ready'],last['proxy_ready'],last['draining']):
                old=self.db.execute('SELECT * FROM endpoint_decisions WHERE pod_uid=? AND sequence=?',(pod_uid,last['sequence'])).fetchone()
                return EndpointDecision(old['workload'],pod_uid,old['status'],old['reason'],old['proxy_generation'])
            raise MeshError('readiness evidence time regressed or conflicted')
        receipt = self.db.execute('''SELECT * FROM pod_proxy_receipts WHERE pod_uid=?
            ORDER BY generation DESC LIMIT 1''', (pod_uid,)).fetchone()
        if not receipt:
            raise MeshError('Pod has no compatible proxy receipt')
        release=self.db.execute('SELECT status FROM proxy_releases WHERE release_id=? AND generation=?',
                                (receipt['release_id'],receipt['generation'])).fetchone()
        previous = self.db.execute('SELECT MAX(sequence) FROM readiness_evidence WHERE pod_uid=?',
                                   (pod_uid,)).fetchone()[0] or 0
        if draining:
            status, reason = 'withdrawn', 'proxy drains connections during restart'
        elif not app_ready:
            status, reason = 'withheld', 'application not ready'
        elif not release or release['status']!='compatible' or not proxy_ready or not receipt['installed'] or not receipt['handshaken']:
            status, reason = 'withheld', 'proxy not installed, handshaken, and ready'
        else:
            status, reason = 'published', 'application and compatible proxy jointly ready'
        with self.db:
            self.db.execute('INSERT INTO readiness_evidence VALUES (?,?,?,?,?,?)',
                            (pod_uid, previous + 1, int(app_ready), int(proxy_ready), int(draining), at_time))
            self.db.execute('INSERT INTO endpoint_decisions VALUES (?,?,?,?,?,?)',
                            (pod_uid, previous + 1, receipt['workload'], receipt['generation'], status, reason))
        return EndpointDecision(receipt['workload'], pod_uid, status, reason, receipt['generation'])

    def rollback(self, release_id: str, failed_generation: int) -> int:
        release = self.db.execute('SELECT * FROM proxy_releases WHERE release_id=? AND generation=?',
                                  (release_id, failed_generation)).fetchone()
        if not release or release['previous_generation'] is None:
            raise MeshError('release has no valid rollback generation')
        predecessor = self.db.execute('''SELECT status FROM proxy_releases
            WHERE release_id=? AND generation=?''',
            (release_id, release['previous_generation'])).fetchone()
        if not predecessor or predecessor['status'] != 'compatible':
            raise MeshError('predecessor is not compatible')
        with self.db:
            self.db.execute('UPDATE proxy_releases SET status=?,reason=? WHERE release_id=? AND generation=?',
                            ('rolled-back', 'failed generation replaced by prior compatible release',
                             release_id, failed_generation))
        return release['previous_generation']

    # ------------------------------------------------- execution-time guarantees
    def _load_contract(self, contract_id: str, version: int):
        row = self.db.execute('SELECT * FROM resource_contracts WHERE contract_id=? AND version=?',
                              (contract_id, version)).fetchone()
        if not row:
            raise MeshError('resource contract is not registered')
        spec = json.loads(row['spec'])
        return build_contract(contract_id, version, row['horizon'],
                              spec['requests'], spec.get('arrangements', ())), row

    def register_cost_profile(self, pod_uid: str, generation: int, costs: dict):
        """Register the synthetic cost profile of one installed proxy generation.

        ``costs`` maps request id to a list of per-stage upper bounds. The
        profile is frozen per (Pod, generation): re-registering identical
        bounds is idempotent, conflicting bounds are rejected instead of
        silently rewriting work already bound to the old profile.
        """
        for request_id, bounds in costs.items():
            for stage_index, bound in enumerate(bounds):
                if not isinstance(bound, int) or not 1 <= bound <= 3:
                    raise MeshError('stage upper bound must be within 1..3 slots')
                old = self.db.execute('''SELECT bound FROM synthetic_cost_profiles
                    WHERE pod_uid=? AND generation=? AND request_id=? AND stage_index=?''',
                                      (pod_uid, generation, request_id, stage_index)).fetchone()
                if old and old['bound'] != bound:
                    raise MeshError(
                        f'cost profile for {request_id} stage {stage_index} frozen at '
                        f'{old["bound"]} for generation {generation}')
                with self.db:
                    self.db.execute('''INSERT OR IGNORE INTO synthetic_cost_profiles
                        VALUES(?,?,?,?,?)''',
                                    (pod_uid, generation, request_id, stage_index, bound))

    def register_resource_contract(self, contract_id: str, version: int, horizon: int,
                                   requests: list, arrangements=()) -> dict:
        """Admit a contract only when one online policy wins every arrangement."""
        old = self.db.execute('SELECT * FROM resource_contracts WHERE contract_id=? AND version=?',
                              (contract_id, version)).fetchone()
        if old:
            spec = json.loads(old['spec'])
            if json.dumps(spec, sort_keys=True) != json.dumps(
                    {'requests': requests, 'arrangements': list(arrangements)}, sort_keys=True) \
                    or old['horizon'] != horizon:
                raise MeshError('resource contract changed at same version')
            return {'contract_id': contract_id, 'version': version,
                    'admitted': bool(old['admitted']), 'reason': old['reason']}
        contract = build_contract(contract_id, version, horizon, requests, list(arrangements))
        policy = solve(contract)
        with self.db:
            self.db.execute('INSERT INTO resource_contracts VALUES(?,?,?,?,?,?)',
                            (contract_id, version, horizon,
                             json.dumps({'requests': requests,
                                         'arrangements': list(arrangements)}, sort_keys=True),
                             int(policy.admitted), policy.reason))
        return {'contract_id': contract_id, 'version': version,
                'admitted': policy.admitted, 'reason': policy.reason}

    def bind_resource_guarantee(self, pod_uid: str, generation: int,
                                contract_id: str, contract_version: int,
                                mode: str = 'isolated') -> dict:
        """Tie an execution guarantee to Pod UID + proxy generation + contract.

        Proxy-owned stage bounds must come from the synthetic cost profile
        registered for this generation -- never inferred from current
        readiness. A guarantee that cannot be honored is stored inactive, and
        this Pod stops carrying capacity for new requests.
        """
        if mode not in ('isolated', 'borrowable'):
            raise MeshError('guarantee mode must be isolated or borrowable')
        contract, row = self._load_contract(contract_id, contract_version)
        active, reason = False, ''
        if not row['admitted']:
            reason = 'contract has no winnable online policy across its release arrangements'
        else:
            mismatch = []
            for stage in contract.stage_order:
                if stage.owner != 'proxy':
                    continue
                profile = self.db.execute('''SELECT bound FROM synthetic_cost_profiles
                    WHERE pod_uid=? AND generation=? AND request_id=? AND stage_index=?''',
                                          (pod_uid, generation, stage.request_id,
                                           stage.index)).fetchone()
                if not profile:
                    mismatch.append(f'{stage.request_id}:{stage.index} lacks registered cost profile')
                elif profile['bound'] != stage.bound:
                    mismatch.append(
                        f'{stage.request_id}:{stage.index} bound {stage.bound} '
                        f'!= registered {profile["bound"]}')
            if mismatch:
                reason = 'registered synthetic cost profile cannot satisfy contract: ' + '; '.join(mismatch)
            else:
                active, reason = True, 'execution guarantee active for this Pod and proxy generation'
        old = self.db.execute('SELECT * FROM resource_guarantees WHERE pod_uid=? AND generation=? '
                              'AND contract_id=? AND contract_version=?',
                              (pod_uid, generation, contract_id, contract_version)).fetchone()
        if old:
            if old['mode'] != mode:
                raise MeshError('guarantee mode cannot change for the same binding')
            if bool(old['active']) != active:
                with self.db:
                    self.db.execute('''UPDATE resource_guarantees SET active=?,reason=?
                        WHERE pod_uid=? AND generation=? AND contract_id=? AND contract_version=?''',
                                    (int(active), reason, pod_uid, generation,
                                     contract_id, contract_version))
        else:
            with self.db:
                self.db.execute('INSERT INTO resource_guarantees VALUES(?,?,?,?,?,?,?)',
                                (pod_uid, generation, contract_id, contract_version,
                                 mode, int(active), reason))
        return {'pod_uid': pod_uid, 'generation': generation,
                'contract_id': contract_id, 'contract_version': contract_version,
                'mode': mode, 'active': active, 'reason': reason}

    def active_guarantee(self, pod_uid: str, generation: int):
        return self.db.execute('''SELECT * FROM resource_guarantees
            WHERE pod_uid=? AND generation=? AND active=1''',
                               (pod_uid, generation)).fetchone()

    def _runtime_key(self, pod_uid, generation, contract_id, contract_version):
        return pod_uid, generation, contract_id, contract_version

    def _load_executor(self, pod_uid: str, generation: int,
                       contract_id: str, contract_version: int):
        contract, _ = self._load_contract(contract_id, contract_version)
        policy = solve(contract)
        row = self.db.execute('SELECT state FROM execution_runtimes WHERE pod_uid=? AND generation=? '
                              'AND contract_id=? AND contract_version=?',
                              self._runtime_key(pod_uid, generation,
                                                contract_id, contract_version)).fetchone()
        if row:
            return contract, ContractExecutor.restore(contract, json.loads(row['state']), policy)
        guarantee = self.db.execute('''SELECT * FROM resource_guarantees
            WHERE pod_uid=? AND generation=? AND contract_id=? AND contract_version=?''',
                                    self._runtime_key(pod_uid, generation,
                                                      contract_id, contract_version)).fetchone()
        if not guarantee:
            raise MeshError('no resource guarantee binding for this Pod/generation/contract')
        if not guarantee['active']:
            raise MeshError('resource guarantee is inactive; new requests have no execution promise')
        return contract, ContractExecutor(contract, policy, guarantee['mode'])

    def _persist_executor(self, executor, pod_uid, generation, contract_id, contract_version, record):
        key = self._runtime_key(pod_uid, generation, contract_id, contract_version)
        with self.db:
            self.db.execute('''INSERT INTO execution_runtimes VALUES(?,?,?,?,?)
                ON CONFLICT(pod_uid,generation,contract_id,contract_version)
                DO UPDATE SET state=excluded.state''',
                            (*key, json.dumps(executor.snapshot(), sort_keys=True)))
            self.db.execute('INSERT OR IGNORE INTO execution_ticks VALUES(?,?,?,?,?,?,?,?,?)',
                            (*key, record.slot, record.runner,
                             json.dumps(list(record.completed), sort_keys=True),
                             json.dumps(sorted(record.observed)),
                             json.dumps(list(record.belief))))
            for request_id, stage_index in record.completed:
                self.db.execute('INSERT OR IGNORE INTO execution_receipts VALUES(?,?,?,?,?,?,?)',
                                (*key, request_id, stage_index,
                                 executor.receipts[(request_id, stage_index)]))
            for slot, request_id, reason in executor.tick_rejected:
                self.db.execute('INSERT INTO rejected_arrivals'
                                '(pod_uid,generation,contract_id,contract_version,slot,request_id,reason)'
                                ' VALUES(?,?,?,?,?,?,?)', (*key, slot, request_id, reason))
        executor.tick_rejected = []

    def execution_tick(self, pod_uid: str, generation: int,
                       contract_id: str, contract_version: int,
                       arrivals=(), external_job=None) -> dict:
        """Run one real slot and persist the actual runner plus receipts."""
        contract, executor = self._load_executor(pod_uid, generation,
                                                 contract_id, contract_version)
        record = executor.tick(tuple(arrivals), external_job)
        self._persist_executor(executor, pod_uid, generation,
                               contract_id, contract_version, record)
        return {'slot': record.slot, 'runner': record.runner,
                'completed': [list(x) for x in record.completed],
                'observed': sorted(record.observed), 'belief': list(record.belief)}

    def completion_receipt(self, pod_uid: str, generation: int,
                           contract_id: str, contract_version: int,
                           request_id: str, stage_index: int) -> dict:
        """Read a persisted receipt. Retries return the same real completion."""
        row = self.db.execute('''SELECT * FROM execution_receipts
            WHERE pod_uid=? AND generation=? AND contract_id=? AND contract_version=?
            AND request_id=? AND stage_index=?''',
                              (pod_uid, generation, contract_id, contract_version,
                               request_id, stage_index)).fetchone()
        if not row:
            raise MeshError(f'no completion receipt for {request_id} stage {stage_index}')
        return {'pod_uid': pod_uid, 'generation': generation,
                'contract_id': contract_id, 'contract_version': contract_version,
                'request_id': request_id, 'stage': stage_index,
                'completed_at_slot': row['completed_at_slot'], 'replayed': True}

    def execution_trace(self, pod_uid: str, generation: int,
                        contract_id: str, contract_version: int) -> list:
        rows = self.db.execute('''SELECT * FROM execution_ticks
            WHERE pod_uid=? AND generation=? AND contract_id=? AND contract_version=?
            ORDER BY slot''',
                               (pod_uid, generation, contract_id, contract_version)).fetchall()
        return [{'slot': r['slot'], 'runner': r['runner'],
                 'completed': json.loads(r['completed']),
                 'observed': json.loads(r['observed']),
                 'belief': json.loads(r['belief'])} for r in rows]

    def rejected_arrivals(self, pod_uid: str, generation: int,
                          contract_id: str, contract_version: int) -> list:
        rows = self.db.execute('''SELECT slot,request_id,reason FROM rejected_arrivals
            WHERE pod_uid=? AND generation=? AND contract_id=? AND contract_version=?
            ORDER BY id''',
                               (pod_uid, generation, contract_id, contract_version)).fetchall()
        return [dict(r) for r in rows]
