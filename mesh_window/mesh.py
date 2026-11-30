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


def _add_column(db: sqlite3.Connection, table: str, column: str, declaration: str):
    """Add a column to a pre-existing offline database without losing evidence."""
    names = {row[1] for row in db.execute(f'PRAGMA table_info({table})')}
    if column not in names:
        db.execute(f'ALTER TABLE {table} ADD COLUMN {column} {declaration}')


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
        CREATE TABLE IF NOT EXISTS host_commands (
          install_id TEXT PRIMARY KEY, pod_uid TEXT NOT NULL,
          workload TEXT NOT NULL, release_id TEXT NOT NULL,
          generation INTEGER NOT NULL, status TEXT NOT NULL,
          bindings TEXT NOT NULL);
        CREATE TABLE IF NOT EXISTS host_proxy_instances (
          pod_uid TEXT PRIMARY KEY, workload TEXT NOT NULL,
          release_id TEXT NOT NULL, generation INTEGER NOT NULL,
          protocols TEXT NOT NULL, slots INTEGER NOT NULL,
          accepted INTEGER NOT NULL);
        CREATE TABLE IF NOT EXISTS host_bindings (
          pod_uid TEXT NOT NULL, service TEXT NOT NULL, slot INTEGER NOT NULL,
          request_category TEXT NOT NULL, category TEXT NOT NULL,
          release_id TEXT NOT NULL, generation INTEGER NOT NULL,
          install_id TEXT NOT NULL,
          PRIMARY KEY(pod_uid,service,slot));
        """)
        _add_column(self.db, 'pod_proxy_receipts', 'slots', 'INTEGER NOT NULL DEFAULT 1')
        _add_column(self.db, 'host_commands', 'bindings', "TEXT NOT NULL DEFAULT '[]'")
        self._rebuild_legacy_host()

    def _rebuild_legacy_host(self):
        host_columns = {row[1] for row in self.db.execute('PRAGMA table_info(host_bindings)')}
        if host_columns and 'slot' in host_columns:
            return
        # The simulated host is disposable state; recreate it in the
        # slot-indexed shape rather than guessing old slot numbers.
        self.db.executescript('''
        DROP TABLE IF EXISTS host_bindings;
        CREATE TABLE host_bindings (
          pod_uid TEXT NOT NULL, service TEXT NOT NULL, slot INTEGER NOT NULL,
          request_category TEXT NOT NULL, category TEXT NOT NULL,
          release_id TEXT NOT NULL, generation INTEGER NOT NULL,
          install_id TEXT NOT NULL,
          PRIMARY KEY(pod_uid,service,slot));
        ''')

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
                installed: bool, handshaken: bool, slots: int = 1):
        if slots < 1:
            raise MeshError('proxy instance slot capacity must be positive')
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
            self.db.execute('''INSERT INTO pod_proxy_receipts
                (pod_uid,generation,workload,release_id,installed,handshaken,slots)
                VALUES (?,?,?,?,?,?,?) ON CONFLICT(pod_uid,generation) DO UPDATE SET
                installed=excluded.installed,handshaken=excluded.handshaken,slots=excluded.slots''',
                (pod_uid, generation, workload, release_id, int(installed), int(handshaken), slots))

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

    # ----- simulated host data plane -------------------------------------
    def _host_install(self, _install_id, pod_uid, workload, release_id, generation,
                      slots, protocols, accepted):
        """Record an installable proxy instance as the host sees it.

        The identity label is accepted for parity with ``host_apply`` but the
        instance row is keyed by the Pod UID and its generation.
        """
        old = self.db.execute('SELECT * FROM host_proxy_instances WHERE pod_uid=?',
                              (pod_uid,)).fetchone()
        if old and old['generation'] > generation:
            raise MeshError('late proxy install cannot overwrite a newer hosted instance')
        with self.db:
            self.db.execute('''INSERT INTO host_proxy_instances VALUES (?,?,?,?,?,?,?)
                ON CONFLICT(pod_uid) DO UPDATE SET
                workload=excluded.workload,release_id=excluded.release_id,
                generation=excluded.generation,protocols=excluded.protocols,
                slots=excluded.slots,accepted=excluded.accepted''',
                            (pod_uid, workload, release_id, generation,
                             json.dumps(sorted(protocols)), slots, int(accepted)))

    def host_apply(self, install_id: str, pod_uid: str, workload: str,
                   release_id: str, generation: int, bindings: list[dict]):
        """Apply one control-plane install to the simulated host.

        The host verifies the Pod UID, the proxy generation, and the install
        identity.  A binding becomes real only here; an unapplied plan is not
        traffic.  Replaying an identical install is idempotent, changing the
        content of an already seen install is rejected, and a late install for
        an older proxy generation cannot overwrite a newer hosted instance.
        The slot count belongs to the installed proxy: aliasing a Pod into
        several services never creates more slots on the host.
        """
        wanted = []
        keys = set()
        for binding in bindings:
            key = (binding['pod_uid'], binding['service'], int(binding.get('slot', 1)))
            if key in keys:
                raise MeshError('duplicate binding in one install')
            keys.add(key)
            if binding['pod_uid'] != pod_uid:
                raise MeshError('install cannot bind another Pod UID')
            wanted.append({'pod_uid': binding['pod_uid'], 'workload': workload,
                           'service': binding['service'], 'slot': key[2],
                           'request_category': binding['request_category'],
                           'category': binding['category']})
        wanted.sort(key=lambda item: (item['service'], item['slot']))
        identity = (pod_uid, workload, release_id, generation)
        cmd = self.db.execute('SELECT * FROM host_commands WHERE install_id=?',
                              (install_id,)).fetchone()
        if cmd:
            stored = json.loads(cmd['bindings'])
            if (cmd['pod_uid'], cmd['workload'], cmd['release_id'], cmd['generation']) != identity \
                    or stored != wanted:
                raise MeshError('install identity reused with different content')
            return {'install_id': install_id, 'status': 'already-applied', 'applied': True,
                    'pod_uid': pod_uid, 'bindings': wanted}
        instance = self.db.execute('SELECT * FROM host_proxy_instances WHERE pod_uid=?',
                                   (pod_uid,)).fetchone()
        eligible = instance is not None and instance['generation'] == generation \
            and instance['release_id'] == release_id and instance['accepted']
        receipt = self.db.execute('SELECT * FROM pod_proxy_receipts WHERE pod_uid=? AND generation=?',
                                  (pod_uid, generation)).fetchone()
        if (not eligible and not receipt) or (receipt and not receipt['installed']):
            raise MeshError('host cannot apply a proxy instance the Pod has not handshaken')
        if instance is None:
            release = self.db.execute('SELECT * FROM proxy_releases WHERE release_id=? AND generation=?',
                                      (release_id, generation)).fetchone()
            if not release or release['status'] != 'compatible':
                raise MeshError('host cannot host an incompatible proxy generation')
            protocols = set(json.loads(release['protocols']))
            slots = receipt['slots'] if receipt else len(bindings)
            self._host_install(install_id, pod_uid, workload, release_id, generation,
                               slots, protocols, True)
            instance = self.db.execute('SELECT * FROM host_proxy_instances WHERE pod_uid=?',
                                       (pod_uid,)).fetchone()
        if instance['generation'] > generation:
            raise MeshError('late proxy install cannot overwrite a newer hosted instance')
        protocols = set(json.loads(instance['protocols']))
        occupied = set()
        for binding in wanted:
            if binding['category'] not in protocols:
                raise MeshError('hosted proxy does not serve binding category')
            if not 1 <= binding['slot'] <= instance['slots']:
                raise MeshError('host binding slot is outside the proxy instance capacity')
            if binding['slot'] in occupied:
                raise MeshError('two services cannot share one indivisible slot')
            occupied.add(binding['slot'])
        others = {row['slot'] for row in self.db.execute(
            'SELECT slot FROM host_bindings WHERE pod_uid=? AND install_id<>?',
            (pod_uid, install_id))}
        if occupied & others:
            raise MeshError('another service already holds that host slot')
        with self.db:
            self.db.execute('INSERT INTO host_commands VALUES (?,?,?,?,?,?,?)',
                            (install_id, pod_uid, workload, release_id, generation, 'applied',
                             json.dumps(wanted, sort_keys=True)))
            for binding in wanted:
                self.db.execute("""INSERT INTO host_bindings
                    (pod_uid,service,slot,request_category,category,release_id,generation,install_id)
                    VALUES (?,?,?,?,?,?,?,?) ON CONFLICT(pod_uid,service,slot) DO UPDATE SET
                    request_category=excluded.request_category,category=excluded.category,
                    release_id=excluded.release_id,generation=excluded.generation,
                    install_id=excluded.install_id""",
                    (binding['pod_uid'], binding['service'], binding['slot'],
                     binding['request_category'], binding['category'],
                     release_id, generation, install_id))
        return {'install_id': install_id, 'status': 'applied', 'applied': True,
                'pod_uid': pod_uid, 'bindings': wanted}

    def host_release(self, install_id: str, pod_uid: str, generation: int,
                     service: str, category: str, slot: int):
        """Remove one actually applied binding.  The host validates identity."""
        binding = self.db.execute("""SELECT * FROM host_bindings
            WHERE pod_uid=? AND service=? AND slot=?""", (pod_uid, service, slot)).fetchone()
        if not binding:
            raise MeshError('binding is not present on the host')
        if (binding['generation'], binding['category'], binding['install_id']) != (
                generation, category, install_id):
            raise MeshError('release does not match the hosted binding identity')
        with self.db:
            self.db.execute('DELETE FROM host_bindings WHERE pod_uid=? AND service=? AND slot=?',
                            (pod_uid, service, slot))
        return {'status': 'released', 'pod_uid': pod_uid, 'service': service, 'slot': slot}

    def host_adopt(self, install_id: str):
        """Recreate the host command record for an install applied earlier.

        Used when a control-plane receipt was lost: the host is the source of
        truth for existing bindings, so the command identity is rebuilt from
        the bindings it already carries instead of inventing new traffic.
        """
        cmd = self.db.execute('SELECT * FROM host_commands WHERE install_id=?',
                              (install_id,)).fetchone()
        if cmd:
            return {'install_id': install_id, 'status': 'present'}
        rows = self.db.execute('SELECT * FROM host_bindings WHERE install_id=?', (install_id,)).fetchall()
        if not rows:
            raise MeshError('no hosted binding carries this install identity')
        pods = {row['pod_uid'] for row in rows}
        identities = {(row['release_id'], row['generation']) for row in rows}
        if len(pods) != 1 or len(identities) != 1:
            raise MeshError('install identity spans several Pods or generations')
        pod = rows[0]['pod_uid']
        instance = self.db.execute('SELECT * FROM host_proxy_instances WHERE pod_uid=?',
                                   (pod,)).fetchone()
        if not instance:
            raise MeshError('hosted binding has no installed proxy instance')
        desired = [{'pod_uid': row['pod_uid'], 'workload': instance['workload'],
                    'service': row['service'], 'slot': row['slot'],
                    'request_category': row['request_category'], 'category': row['category']}
                   for row in rows]
        desired.sort(key=lambda item: (item['service'], item['slot']))
        with self.db:
            self.db.execute('INSERT INTO host_commands VALUES (?,?,?,?,?,?,?)',
                            (install_id, pod, instance['workload'], instance['release_id'],
                             instance['generation'], 'applied',
                             json.dumps(desired, sort_keys=True)))
        return {'install_id': install_id, 'status': 'adopted', 'pod_uid': pod}

    def host_set_accepted(self, pod_uid: str, accepted: bool):
        """Mark whether the hosted proxy instance may still take new traffic."""
        instance = self.db.execute('SELECT * FROM host_proxy_instances WHERE pod_uid=?',
                                   (pod_uid,)).fetchone()
        if not instance:
            raise MeshError('Pod has no hosted proxy instance')
        with self.db:
            self.db.execute('UPDATE host_proxy_instances SET accepted=? WHERE pod_uid=?',
                            (int(accepted), pod_uid))
        return {'pod_uid': pod_uid, 'accepted': bool(accepted)}

    def host_instances(self, pod_uid: str | None = None):
        if pod_uid is None:
            rows = self.db.execute('SELECT * FROM host_proxy_instances ORDER BY pod_uid').fetchall()
        else:
            rows = self.db.execute('SELECT * FROM host_proxy_instances WHERE pod_uid=?',
                                   (pod_uid,)).fetchall()
        result = []
        for row in rows:
            item = dict(row)
            item['protocols'] = json.loads(item['protocols'])
            item['accepted'] = bool(item['accepted'])
            result.append(item)
        return result

    def host_command(self, install_id: str):
        row = self.db.execute('SELECT * FROM host_commands WHERE install_id=?',
                              (install_id,)).fetchone()
        return dict(row) if row else None

    def host_bindings(self, pod_uid: str | None = None):
        if pod_uid is None:
            rows = self.db.execute('SELECT * FROM host_bindings ORDER BY pod_uid,service,slot').fetchall()
        else:
            rows = self.db.execute('SELECT * FROM host_bindings WHERE pod_uid=? ORDER BY service,slot',
                                   (pod_uid,)).fetchall()
        return [dict(row) for row in rows]

    def host_query(self, pod_uid: str | None = None, service: str | None = None):
        rows = self.host_bindings(pod_uid)
        if service is not None:
            rows = [row for row in rows if row['service'] == service]
        return {'bindings': rows, 'count': len(rows)}
