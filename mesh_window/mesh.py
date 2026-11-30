"""Sidecar injection ownership, proxy rollout, and joint readiness decisions."""

import json
import sqlite3
from dataclasses import dataclass


class MeshError(ValueError):
    pass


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
