"""CLI for versioned proxy and service-capacity events."""
import argparse,hashlib,json,sqlite3
from .capacity import ServiceWindow

def apply(book,event):
    kind=event['kind'];p=event['data']
    if kind=='contract':
        book.mesh.contract(p['namespace'],p['version'],p['enabled'],set(p['required_protocols']),p['security_context'])
        return {'status':'recorded'}
    if kind=='template':
        return {'status':book.mesh.template(p['workload'],p['version'],p['namespace'],p['manual_proxy'],p['auto_inject'],p['security_context'])}
    if kind=='release':
        return {'status':book.mesh.release(p['release_id'],p['generation'],set(p['protocols']),p.get('previous_generation'),p['namespace'])}
    if kind=='receipt':
        book.mesh.receipt(p['pod_uid'],p['workload'],p['release_id'],p['generation'],p['installed'],p['handshaken'])
        return {'status':'recorded'}
    if kind=='readiness':
        decision=book.mesh.readiness(p['pod_uid'],p['app_ready'],p['proxy_ready'],p['draining'],p['at_time'])
        return {'status':decision.status,'reason':decision.reason,'generation':decision.proxy_generation}
    if kind=='rollback':return {'generation':book.mesh.rollback(p['release_id'],p['failed_generation']),'status':'rolled-back'}
    if kind=='promise':
        book.promise(p['service'],p['minimum_ready'],p['version']);return {'status':'recorded'}
    if kind=='join':
        book.join(p['service'],p['pod_uid'],p['workload'],p['at_time']);return {'status':'recorded'}
    if kind=='require_guarantee':
        book.require_guarantee(p['service'],p['contract_id'],p['contract_version'],p['version'])
        return {'status':'recorded'}
    if kind=='wave':return book.propose(p['id'],p['service'],p['release_id'],p['generation'],p['targets'])
    if kind=='cancel_wave':return book.cancel(p['id'])
    if kind=='audit':return book.audit(p['service'])
    if kind=='cost_profile':
        book.mesh.register_cost_profile(p['pod_uid'],p['generation'],p['costs']);return {'status':'recorded'}
    if kind=='resource_contract':
        return book.mesh.register_resource_contract(p['contract_id'],p['version'],p['horizon'],
            p['requests'],p.get('arrangements',()))
    if kind=='guarantee':
        return book.mesh.bind_resource_guarantee(p['pod_uid'],p['generation'],
            p['contract_id'],p['contract_version'],p.get('mode','isolated'))
    if kind=='execution_tick':
        return book.mesh.execution_tick(p['pod_uid'],p['generation'],
            p['contract_id'],p['contract_version'],tuple(p.get('arrivals',())),p.get('external_job'))
    raise ValueError('unsupported event kind: '+kind)

def run(db_path,scenario):
    db=sqlite3.connect(db_path);db.row_factory=sqlite3.Row
    book=ServiceWindow(db);trace=[]
    try:
        for event in scenario['events']:
            key=event.get('event_id') or hashlib.sha256(json.dumps(event,sort_keys=True).encode()).hexdigest()
            payload=json.dumps(event,sort_keys=True)
            prior=db.execute('SELECT * FROM event_log WHERE id=?',(key,)).fetchone()
            if prior:
                if prior['payload']!=payload:raise ValueError('event ID reused with different payload')
                result=json.loads(prior['result'])
            else:
                result=apply(book,event)
                with db:db.execute('INSERT INTO event_log VALUES(?,?,?)',(key,payload,json.dumps(result,sort_keys=True)))
            trace.append({'kind':event['kind'],'result':result})
        return {'trace':trace,'outcome':trace[-1]['result'] if trace else {}}
    finally:db.close()

def main(argv=None):
    parser=argparse.ArgumentParser();parser.add_argument('command',choices=['contract','rollout','handoff','demo'])
    parser.add_argument('--db',default='mesh-window.sqlite');parser.add_argument('--fixture',required=True)
    a=parser.parse_args(argv)
    with open(a.fixture,encoding='utf8') as f:scenario=json.load(f)
    print(json.dumps(run(a.db,scenario),ensure_ascii=False,indent=2))
if __name__=='__main__':main()
