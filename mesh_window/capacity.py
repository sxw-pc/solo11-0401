"""Service-level capacity promises during proxy rollout windows."""
import json
import sqlite3
from .mesh import MeshBook,MeshError

class ServiceWindow:
    def __init__(self,db:sqlite3.Connection):
        self.db=db
        self.mesh=MeshBook(db)
        db.executescript('''
        CREATE TABLE IF NOT EXISTS services(id TEXT PRIMARY KEY, minimum_ready INTEGER NOT NULL,
          version INTEGER NOT NULL);
        CREATE TABLE IF NOT EXISTS service_members(service TEXT NOT NULL,pod_uid TEXT PRIMARY KEY,
          workload TEXT NOT NULL,joined_at INTEGER NOT NULL);
        CREATE TABLE IF NOT EXISTS rollout_waves(id TEXT PRIMARY KEY,service TEXT NOT NULL,
          release_id TEXT NOT NULL,generation INTEGER NOT NULL,targets TEXT NOT NULL,
          status TEXT NOT NULL,reason TEXT NOT NULL);
        CREATE TABLE IF NOT EXISTS capacity_decisions(id INTEGER PRIMARY KEY,service TEXT NOT NULL,
          wave_id TEXT,ready_count INTEGER NOT NULL,minimum_ready INTEGER NOT NULL,
          status TEXT NOT NULL,evidence TEXT NOT NULL);
        CREATE TABLE IF NOT EXISTS guarantee_requirements(
          service TEXT PRIMARY KEY, contract_id TEXT NOT NULL,
          contract_version INTEGER NOT NULL, version INTEGER NOT NULL);
        CREATE TABLE IF NOT EXISTS event_log(id TEXT PRIMARY KEY,payload TEXT NOT NULL,result TEXT NOT NULL);
        ''')

    def require_guarantee(self,service:str,contract_id:str,contract_version:int,version:int):
        """Bind service admission to an execution-time resource guarantee.

        Once required, a Pod counts toward current capacity only when its
        current proxy generation holds an active guarantee for this contract
        version. Services that never require one keep the legacy ready-only
        entry path untouched.
        """
        if version < 1:raise MeshError('guarantee requirement version must be positive')
        existing=self.db.execute('SELECT * FROM guarantee_requirements WHERE service=?',(service,)).fetchone()
        if existing and version<=existing['version']:
            if version==existing['version'] and existing['contract_id']==contract_id \
                    and existing['contract_version']==contract_version:return
            raise MeshError('guarantee requirement version must advance')
        if not self.db.execute('SELECT 1 FROM resource_contracts WHERE contract_id=? AND version=?',
                               (contract_id,contract_version)).fetchone():
            raise MeshError('required resource contract is not registered')
        with self.db:
            self.db.execute('INSERT INTO guarantee_requirements VALUES(?,?,?,?) '
                            'ON CONFLICT(service) DO UPDATE SET contract_id=excluded.contract_id,'
                            'contract_version=excluded.contract_version,version=excluded.version',
                            (service,contract_id,contract_version,version))

    def promise(self,service:str,minimum_ready:int,version:int):
        if minimum_ready<1:raise MeshError('minimum service capacity must be positive')
        existing=self.db.execute('SELECT * FROM services WHERE id=?',(service,)).fetchone()
        if existing and version<=existing['version']:
            if version==existing['version'] and minimum_ready==existing['minimum_ready']:return
            raise MeshError('service promise version must advance')
        with self.db:
            self.db.execute('INSERT INTO services VALUES(?,?,?) ON CONFLICT(id) DO UPDATE SET minimum_ready=excluded.minimum_ready,version=excluded.version',
                            (service,minimum_ready,version))

    def join(self,service:str,pod_uid:str,workload:str,at_time:int):
        if not self.db.execute('SELECT 1 FROM services WHERE id=?',(service,)).fetchone():
            raise MeshError('service promise missing')
        old=self.db.execute('SELECT * FROM service_members WHERE pod_uid=?',(pod_uid,)).fetchone()
        if old:
            if (old['service'],old['workload'])!=(service,workload):raise MeshError('Pod UID cannot change service owner')
            return
        with self.db:
            self.db.execute('INSERT INTO service_members VALUES(?,?,?,?)',(service,pod_uid,workload,at_time))

    def current(self,service:str):
        promise=self.db.execute('SELECT * FROM services WHERE id=?',(service,)).fetchone()
        if not promise:raise MeshError('service promise missing')
        members=self.db.execute('SELECT * FROM service_members WHERE service=? ORDER BY pod_uid',(service,)).fetchall()
        ready=[];unready={}
        for member in members:
            pod=member['pod_uid']
            latest=self.db.execute('SELECT * FROM endpoint_decisions WHERE pod_uid=? ORDER BY sequence DESC LIMIT 1',(pod,)).fetchone()
            receipt=self.db.execute('SELECT * FROM pod_proxy_receipts WHERE pod_uid=? ORDER BY generation DESC LIMIT 1',(pod,)).fetchone()
            release=self.db.execute('SELECT status FROM proxy_releases WHERE release_id=? AND generation=?',
                                    (receipt['release_id'],receipt['generation'])).fetchone() if receipt else None
            template=self.db.execute('SELECT * FROM pod_templates WHERE workload=? ORDER BY version DESC LIMIT 1',(member['workload'],)).fetchone()
            contract=self.db.execute('SELECT * FROM injection_contracts WHERE namespace=? ORDER BY version DESC LIMIT 1',(template['namespace'],)).fetchone() if template else None
            release_caps=self.db.execute('SELECT protocols FROM proxy_releases WHERE release_id=? AND generation=?',
                                         (receipt['release_id'],receipt['generation'])).fetchone() if receipt else None
            current_contract=bool(template and contract and contract['enabled'] and template['status']=='accepted'
                                  and template['security_context']==contract['security_context']
                                  and release_caps and set(json.loads(contract['required_protocols']))<=set(json.loads(release_caps['protocols'])))
            requirement=self.db.execute('SELECT * FROM guarantee_requirements WHERE service=?',(service,)).fetchone()
            guarantee_ok=True;guarantee_reason=None
            if requirement and receipt:
                guarantee=self.db.execute('''SELECT * FROM resource_guarantees
                    WHERE pod_uid=? AND generation=? AND contract_id=? AND contract_version=?''',
                    (pod,receipt['generation'],requirement['contract_id'],requirement['contract_version'])).fetchone()
                if not guarantee:
                    guarantee_ok=False
                    guarantee_reason='no execution guarantee bound to Pod and current proxy generation'
                elif not guarantee['active']:
                    guarantee_ok=False
                    guarantee_reason='execution guarantee inactive: '+guarantee['reason']
            if latest and latest['status']=='published' and receipt and release and release['status']=='compatible' and latest['proxy_generation']==receipt['generation'] and current_contract and guarantee_ok:
                ready.append(pod)
            else:
                if guarantee_reason:reason=guarantee_reason
                elif not current_contract:reason='current contract or release invalid'
                elif latest:reason=latest['reason']
                else:reason='no endpoint evidence'
                unready[pod]=reason
        return {'service':service,'ready':ready,'unready':unready,'ready_count':len(ready),
                'minimum_ready':promise['minimum_ready'],'continuous':len(ready)>=promise['minimum_ready']}

    def propose(self,wave_id:str,service:str,release_id:str,generation:int,targets:list[str]):
        old=self.db.execute('SELECT * FROM rollout_waves WHERE id=?',(wave_id,)).fetchone()
        if old:
            if (old['service'],old['release_id'],old['generation'],json.loads(old['targets']))!=(service,release_id,generation,targets):
                raise MeshError('wave ID reused with different plan')
            return {'status':old['status'],'reason':old['reason']}
        current=self.current(service)
        reserved=set()
        for wave in self.db.execute('SELECT targets FROM rollout_waves WHERE service=? AND status="admitted"',(service,)):
            reserved.update(json.loads(wave['targets']))
        reserved_ready=reserved & set(current['ready'])
        release=self.db.execute('SELECT * FROM proxy_releases WHERE release_id=? AND generation=?',(release_id,generation)).fetchone()
        members={r['pod_uid'] for r in self.db.execute('SELECT pod_uid FROM service_members WHERE service=?',(service,))}
        if not release or release['status']!='compatible':status,reason='blocked','proxy release not compatible'
        elif not targets or len(targets)!=len(set(targets)) or not set(targets)<=members:
            status,reason='blocked','wave targets not owned by service'
        elif current['ready_count']-len((set(targets)|reserved_ready)&set(current['ready']))<current['minimum_ready']:
            status,reason='blocked','rollout would break minimum service capacity'
        else:status,reason='admitted','capacity remains above service promise'
        with self.db:
            self.db.execute('INSERT INTO rollout_waves VALUES(?,?,?,?,?,?,?)',
                            (wave_id,service,release_id,generation,json.dumps(targets),status,reason))
            self.db.execute('INSERT INTO capacity_decisions(service,wave_id,ready_count,minimum_ready,status,evidence) VALUES(?,?,?,?,?,?)',
                            (service,wave_id,current['ready_count'],current['minimum_ready'],status,
                             json.dumps({**current,'reserved_ready':sorted(reserved_ready)},sort_keys=True)))
        return {'status':status,'reason':reason,'reserved_ready':sorted(reserved_ready),**current}

    def cancel(self,wave_id:str):
        wave=self.db.execute('SELECT * FROM rollout_waves WHERE id=?',(wave_id,)).fetchone()
        if not wave:raise MeshError('unknown wave')
        if wave['status']=='cancelled':return {'status':'cancelled','wave_id':wave_id}
        if wave['status']!='admitted':raise MeshError('only admitted wave may be cancelled')
        with self.db:
            self.db.execute('UPDATE rollout_waves SET status="cancelled",reason="operator released reservation" WHERE id=?',(wave_id,))
        return {'status':'cancelled','wave_id':wave_id}

    def audit(self,service:str):
        current=self.current(service)
        history=[dict(row) for row in self.db.execute('SELECT * FROM capacity_decisions WHERE service=? ORDER BY id',(service,))]
        return {'current':current,'history':history}
