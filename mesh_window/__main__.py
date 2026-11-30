"""CLI for versioned proxy, shared-slot capacity, and host binding events."""
import argparse, hashlib, json, sqlite3

from .capacity import ServiceWindow


def apply(book, event):
    kind = event['kind']
    p = event['data']
    if kind == 'contract':
        book.mesh.contract(p['namespace'], p['version'], p['enabled'],
                           set(p['required_protocols']), p['security_context'])
        return {'status': 'recorded'}
    if kind == 'template':
        return {'status': book.mesh.template(p['workload'], p['version'], p['namespace'],
                                             p['manual_proxy'], p['auto_inject'], p['security_context'])}
    if kind == 'release':
        return {'status': book.mesh.release(p['release_id'], p['generation'], set(p['protocols']),
                                            p.get('previous_generation'), p['namespace'])}
    if kind == 'receipt':
        book.mesh.receipt(p['pod_uid'], p['workload'], p['release_id'], p['generation'],
                          p['installed'], p['handshaken'], p.get('slots', 1))
        return {'status': 'recorded'}
    if kind == 'readiness':
        decision = book.mesh.readiness(p['pod_uid'], p['app_ready'], p['proxy_ready'],
                                       p['draining'], p['at_time'])
        return {'status': decision.status, 'reason': decision.reason,
                'generation': decision.proxy_generation}
    if kind == 'rollback':
        return {'generation': book.mesh.rollback(p['release_id'], p['failed_generation']),
                'status': 'rolled-back'}
    if kind == 'promise':
        book.promise(p['service'], p['minimum_ready'], p['version'])
        return {'status': 'recorded'}
    if kind == 'service_contract':
        book.contract(p['service'], p['version'], p.get('needs'),
                      p.get('minimum_ready'))
        return {'status': 'recorded', 'requirements': book.requirements(p['service'])}
    if kind == 'join':
        book.join(p['service'], p['pod_uid'], p['workload'], p['at_time'], p.get('slots', 1))
        return {'status': 'recorded'}
    if kind == 'alias':
        book.alias(p['service'], p['pod_uid'], p['workload'], p['at_time'])
        return {'status': 'recorded'}
    if kind == 'wave':
        return book.propose(p['id'], p['service'], p['release_id'], p['generation'], p['targets'])
    if kind == 'shared_wave':
        return book.propose_joint(p['id'], p['release_id'], p['generation'],
                                  p.get('input_waves'), p.get('waves'), p.get('choice'))
    if kind == 'cancel_wave':
        return book.cancel(p['id'])
    if kind == 'host_apply':
        return book.host.host_apply(p['install_id'], p['pod_uid'], p['workload'],
                                    p['release_id'], p['generation'], p['bindings'])
    if kind == 'host_release':
        return book.host.host_release(p['install_id'], p['pod_uid'], p['generation'],
                                      p['service'], p['category'], p['slot'])
    if kind == 'host_set_accepted':
        return book.host.host_set_accepted(p['pod_uid'], p['accepted'])
    if kind == 'host_query':
        return book.host_query(p.get('pod_uid'), p.get('service'))
    if kind == 'host_install_ack':
        payload = p['install']
        return book.submit(payload, p.get('deliver_receipt', True))
    if kind == 'animate_wave':
        return book.bind(p['id'])
    if kind == 'move':
        return book.move(p['id'], p['service'], p['from_pod'], p['to_pod'])
    if kind == 'audit':
        return book.audit(p['service'])
    raise ValueError('unsupported event kind: ' + kind)


def run(db_path, scenario):
    db = sqlite3.connect(db_path)
    db.row_factory = sqlite3.Row
    book = ServiceWindow(db)
    trace = []
    try:
        for event in scenario['events']:
            key = event.get('event_id') or hashlib.sha256(
                json.dumps(event, sort_keys=True).encode()).hexdigest()
            payload = json.dumps(event, sort_keys=True)
            prior = db.execute('SELECT * FROM event_log WHERE id=?', (key,)).fetchone()
            if prior:
                if prior['payload'] != payload:
                    raise ValueError('event ID reused with different payload')
                result = json.loads(prior['result'])
            else:
                result = apply(book, event)
                with db:
                    db.execute('INSERT INTO event_log VALUES(?,?,?)',
                               (key, payload, json.dumps(result, sort_keys=True)))
            trace.append({'kind': event['kind'], 'result': result})
        return {'trace': trace, 'outcome': trace[-1]['result'] if trace else {}}
    finally:
        db.close()


def main(argv=None):
    parser = argparse.ArgumentParser()
    parser.add_argument('command', choices=['contract', 'rollout', 'handoff', 'host-apply',
                                            'host-query', 'demo'])
    parser.add_argument('--db', default='mesh-window.sqlite')
    parser.add_argument('--fixture')
    parser.add_argument('--install')
    a = parser.parse_args(argv)
    if a.command == 'host-query':
        with sqlite3.connect(a.db) as db:
            db.row_factory = sqlite3.Row
            result = ServiceWindow(db).host_query()
        print(json.dumps(result, ensure_ascii=False, indent=2))
        return
    if a.command == 'host-apply':
        if not a.install:
            parser.error('host-apply needs --install with a JSON install payload')
        payload = json.loads(a.install)
        with sqlite3.connect(a.db) as db:
            db.row_factory = sqlite3.Row
            window = ServiceWindow(db)
            result = window.host.host_apply(payload['install_id'], payload['pod_uid'],
                                            payload['workload'], payload['release_id'],
                                            payload['generation'], payload['bindings'])
        print(json.dumps(result, ensure_ascii=False, indent=2))
        return
    if not a.fixture:
        parser.error('a fixture is required for this command')
    with open(a.fixture, encoding='utf8') as f:
        scenario = json.load(f)
    print(json.dumps(run(a.db, scenario), ensure_ascii=False, indent=2))


if __name__ == '__main__':
    main()
