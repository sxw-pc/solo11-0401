"""Service capacity promises, shared proxy slots, and rollout execution.

A service promise may now be a set of *request-category slot requirements*
instead of a single minimum instance count.  Several services may reference
the same Pod UID, but a Pod's accepted categories and total slots belong to
the proxy instance it currently handshook: adding a service alias never
duplicates capacity.  One request occupies one indivisible slot on an instance
that serves its category, and every promised need of every service in an
upgrade request must be allocated at the same time as the slots already
promised to the other services.  The legacy single-service ``promise`` /
``propose`` / ``cancel`` interface keeps its old counting rules.

A wave names the Pods being upgraded.  Joint admission therefore searches for
replacement slots for the traffic those Pods really carry, over the bindings
the simulated host reports.  It never silently picks which service goes first:
when the whole request cannot fit, every executable subset is offered back to
the requester as data.

A wave only becomes traffic through the host.  ``install_plans`` is the
control-plane install request; ``submit`` / ``host_apply`` is the separate host
submission, and a receipt may be lost without undoing the applied binding.  A
migration releases its source Pod only from the host evidence of the applied
destination; a plan alone is never withdrawn or drained.  Cancelling stops the
upgrade intent only.  The two planes may be observed through two independent
SQLite connections.
"""
import itertools
import json
import sqlite3
from collections import Counter

from .mesh import MeshBook, MeshError


def _columns(db, table):
    return {row[1] for row in db.execute(f'PRAGMA table_info({table})')}


class ServiceWindow:
    MAX_PODS = 4
    MAX_SERVICES = 3
    MAX_REQUIREMENTS = 6

    def __init__(self, db: sqlite3.Connection, host: MeshBook | None = None):
        self.db = db
        self.mesh = MeshBook(db)
        # ``host`` is the MeshBook that owns the host tables.  It may sit on a
        # second, independently committed connection; when omitted the same
        # offline database carries both the plan and the applied state.
        self.host = host if host is not None else self.mesh
        db.executescript('''
        CREATE TABLE IF NOT EXISTS services(id TEXT PRIMARY KEY, minimum_ready INTEGER NOT NULL,
          version INTEGER NOT NULL);
        CREATE TABLE IF NOT EXISTS service_members(service TEXT NOT NULL,pod_uid TEXT NOT NULL,
          workload TEXT NOT NULL,joined_at INTEGER NOT NULL,slots INTEGER NOT NULL DEFAULT 1,
          PRIMARY KEY(service,pod_uid));
        CREATE TABLE IF NOT EXISTS service_requirements(service TEXT NOT NULL,category TEXT NOT NULL,
          slots INTEGER NOT NULL,version INTEGER NOT NULL,
          PRIMARY KEY(service,category));
        CREATE TABLE IF NOT EXISTS rollout_waves(id TEXT PRIMARY KEY,service TEXT NOT NULL,
          release_id TEXT NOT NULL,generation INTEGER NOT NULL,targets TEXT NOT NULL,
          status TEXT NOT NULL,reason TEXT NOT NULL);
        CREATE TABLE IF NOT EXISTS capacity_decisions(id INTEGER PRIMARY KEY,service TEXT NOT NULL,
          wave_id TEXT,ready_count INTEGER NOT NULL,minimum_ready INTEGER NOT NULL,
          status TEXT NOT NULL,evidence TEXT NOT NULL);
        CREATE TABLE IF NOT EXISTS joint_waves(wave_id TEXT PRIMARY KEY,status TEXT NOT NULL,
          reason TEXT NOT NULL,plan TEXT NOT NULL,shortfall TEXT NOT NULL,
          alternatives TEXT NOT NULL,shortfall_kind TEXT NOT NULL DEFAULT '',
          requested TEXT NOT NULL DEFAULT '[]',choice TEXT,
          completed INTEGER NOT NULL DEFAULT 0);
        CREATE TABLE IF NOT EXISTS migrations(plan_id TEXT PRIMARY KEY,joint_id TEXT NOT NULL,
          wave_id TEXT NOT NULL,service TEXT NOT NULL,request_category TEXT NOT NULL,
          category TEXT NOT NULL,slots INTEGER NOT NULL,rank INTEGER NOT NULL,
          source_pod TEXT,source_slot INTEGER,target_pod TEXT NOT NULL,slot INTEGER NOT NULL,
          status TEXT NOT NULL,install_payload TEXT,receipt TEXT,release_payload TEXT);
        CREATE TABLE IF NOT EXISTS event_log(id TEXT PRIMARY KEY,payload TEXT NOT NULL,
          result TEXT NOT NULL);
        ''')
        self._widen_schema(db)

    @staticmethod
    def _widen_schema(db):
        """Keep offline databases from the first version usable in place."""
        if 'slots' not in _columns(db, 'service_members'):
            db.executescript('''
            ALTER TABLE service_members RENAME TO service_members_legacy;
            CREATE TABLE service_members(service TEXT NOT NULL,pod_uid TEXT NOT NULL,
              workload TEXT NOT NULL,joined_at INTEGER NOT NULL,slots INTEGER NOT NULL DEFAULT 1,
              PRIMARY KEY(service,pod_uid));
            INSERT INTO service_members(service,pod_uid,workload,joined_at,slots)
              SELECT service,pod_uid,workload,joined_at,1 FROM service_members_legacy;
            DROP TABLE service_members_legacy;
            ''')
        migrations = _columns(db, 'migrations')
        if migrations:
            for name, declaration in (('joint_id', "TEXT NOT NULL DEFAULT ''"),
                                      ('slot', 'INTEGER NOT NULL DEFAULT 1'),
                                      ('source_slot', 'INTEGER')):
                if name not in migrations:
                    db.execute(f'ALTER TABLE migrations ADD COLUMN {name} {declaration}')
        joint = _columns(db, 'joint_waves')
        if joint and 'shortfall_kind' not in joint:
            db.execute("ALTER TABLE joint_waves ADD COLUMN shortfall_kind TEXT NOT NULL DEFAULT ''")
        if joint and 'requested' not in joint:
            db.execute("ALTER TABLE joint_waves ADD COLUMN requested TEXT NOT NULL DEFAULT '[]'")

    # ------------------------------------------------------------------
    # Promises, aliases, and the legacy single-service interface
    # ------------------------------------------------------------------
    def promise(self, service, minimum_ready, version):
        if minimum_ready < 1:
            raise MeshError('minimum service capacity must be positive')
        existing = self.db.execute('SELECT * FROM services WHERE id=?', (service,)).fetchone()
        if existing and version <= existing['version']:
            if version == existing['version'] and minimum_ready == existing['minimum_ready']:
                return
            raise MeshError('service promise version must advance')
        with self.db:
            self.db.execute('''INSERT INTO services VALUES(?,?,?) ON CONFLICT(id) DO UPDATE SET
                minimum_ready=excluded.minimum_ready,version=excluded.version''',
                            (service, minimum_ready, version))

    def contract(self, service, version, needs=None, minimum_ready=None):
        """Declare a service promise as request-category slot requirements.

        ``minimum_ready`` declares one ``default`` category; ``needs`` is the
        general form.  The contract is all promised needs together, so an
        allocation that covers only some of them is not a promise.
        """
        normalized = {}
        for category, needed in (needs or {}).items():
            if not isinstance(category, str) or not category:
                raise MeshError('request category must be a non-empty name')
            if not isinstance(needed, int) or isinstance(needed, bool) or needed < 1:
                raise MeshError('request category slots must be positive')
            normalized[category] = needed
        if minimum_ready is not None:
            if 'default' in normalized:
                raise MeshError('default category declared twice')
            if not isinstance(minimum_ready, int) or isinstance(minimum_ready, bool) or minimum_ready < 1:
                raise MeshError('minimum service capacity must be positive')
            normalized['default'] = minimum_ready
        if not normalized:
            raise MeshError('service contract needs at least one category')
        total = sum(normalized.values())
        existing = self.db.execute('SELECT * FROM services WHERE id=?', (service,)).fetchone()
        if existing and version <= existing['version']:
            old = {row['category']: row['slots'] for row in self.db.execute(
                'SELECT category,slots FROM service_requirements WHERE service=?', (service,))}
            if version == existing['version'] and total == existing['minimum_ready'] \
                    and old == normalized:
                return
            raise MeshError('service promise version must advance')
        with self.db:
            self.db.execute('''INSERT INTO services VALUES(?,?,?) ON CONFLICT(id) DO UPDATE SET
                minimum_ready=excluded.minimum_ready,version=excluded.version''',
                            (service, total, version))
            self.db.execute('DELETE FROM service_requirements WHERE service=?', (service,))
            for category, needed in normalized.items():
                self.db.execute('INSERT INTO service_requirements VALUES(?,?,?,?)',
                                (service, category, needed, version))

    def requirements(self, service):
        promise = self.db.execute('SELECT * FROM services WHERE id=?', (service,)).fetchone()
        if not promise:
            raise MeshError('service promise missing')
        rows = self.db.execute('SELECT category,slots FROM service_requirements WHERE service=? '
                               'ORDER BY category', (service,)).fetchall()
        return {'service': service, 'minimum_ready': promise['minimum_ready'],
                'version': promise['version'],
                'needs': {row['category']: row['slots'] for row in rows}}

    def join(self, service, pod_uid, workload, at_time, slots=1):
        """Legacy membership: one service per Pod UID, no aliasing."""
        if slots < 1:
            raise MeshError('service member slot capacity must be positive')
        if not self.db.execute('SELECT 1 FROM services WHERE id=?', (service,)).fetchone():
            raise MeshError('service promise missing')
        old = self.db.execute('SELECT * FROM service_members WHERE pod_uid=?', (pod_uid,)).fetchone()
        if old:
            if (old['service'], old['workload']) != (service, workload):
                raise MeshError('Pod UID cannot change service owner')
            return
        with self.db:
            self.db.execute('INSERT INTO service_members(service,pod_uid,workload,joined_at,slots) '
                            'VALUES(?,?,?,?,?)', (service, pod_uid, workload, at_time, slots))

    def alias(self, service, pod_uid, workload, at_time):
        """Reference an existing Pod UID from one more service.

        The membership row records the reference only; the accepted categories
        and the total slot count stay with the Pod's current proxy instance, so
        an extra alias never produces an extra slot.
        """
        if not self.db.execute('SELECT 1 FROM services WHERE id=?', (service,)).fetchone():
            raise MeshError('service promise missing')
        aliased = self.instance(pod_uid)
        if not aliased or aliased['workload'] != workload:
            raise MeshError('Pod has no handshaken proxy instance to alias')
        if not self.db.execute('SELECT 1 FROM service_members WHERE pod_uid=?', (pod_uid,)).fetchone():
            raise MeshError('Pod must already belong to a service before it is aliased')
        with self.db:
            self.db.execute('''INSERT INTO service_members(service,pod_uid,workload,joined_at,slots)
                VALUES(?,?,?,?,?) ON CONFLICT(service,pod_uid) DO NOTHING''',
                            (service, pod_uid, workload, at_time, aliased['slots']))

    def members(self, service):
        return [row['pod_uid'] for row in self.db.execute(
            'SELECT pod_uid FROM service_members WHERE service=? ORDER BY pod_uid', (service,))]

    def _service_needs(self, service):
        needs = self.requirements(service)['needs']
        return dict(needs) if needs else {'*': self.requirements(service)['minimum_ready']}

    # ------------------------------------------------------------------
    # Proxy instances and the legacy readiness view
    # ------------------------------------------------------------------
    def instance(self, pod_uid):
        """The current proxy instance of a Pod.

        Capacity, accepted categories, and acceptance come from the simulated
        host (what really runs there); release, template, and contract
        eligibility come from the control plane.  A rolled-back release or a
        template that no longer qualifies can therefore never become a fresh
        destination.
        """
        hosted = self.host.host_instances(pod_uid)
        receipt = self.db.execute('''SELECT * FROM pod_proxy_receipts WHERE pod_uid=?
            ORDER BY generation DESC LIMIT 1''', (pod_uid,)).fetchone()
        if hosted:
            current = hosted[0]
            workload, release_id, generation = (current['workload'], current['release_id'],
                                                current['generation'])
            protocols, slots = set(current['protocols']), current['slots']
            accepted, installed, handshaken = current['accepted'], True, True
            categories = set(protocols)
        elif receipt:
            workload, release_id, generation = (receipt['workload'], receipt['release_id'],
                                                receipt['generation'])
            slots, accepted = receipt['slots'], True
            installed, handshaken = bool(receipt['installed']), bool(receipt['handshaken'])
            release = self.db.execute('SELECT * FROM proxy_releases WHERE release_id=? AND generation=?',
                                      (release_id, generation)).fetchone()
            protocols = set(json.loads(release['protocols'])) if release else set()
            categories = set(protocols)
        else:
            return None
        release = self.db.execute('SELECT * FROM proxy_releases WHERE release_id=? AND generation=?',
                                  (release_id, generation)).fetchone()
        template = self.db.execute('SELECT * FROM pod_templates WHERE workload=? ORDER BY version DESC LIMIT 1',
                                   (workload,)).fetchone()
        contract = self.db.execute('SELECT * FROM injection_contracts WHERE namespace=? ORDER BY version DESC LIMIT 1',
                                   (template['namespace'],)).fetchone() if template else None
        return {'pod_uid': pod_uid, 'workload': workload,
                'release_id': release_id, 'generation': generation,
                'installed': installed, 'handshaken': handshaken,
                'slots': slots, 'accepted': accepted,
                'protocols': protocols, 'categories': categories,
                'release_status': release['status'] if release else None,
                'template_status': template['status'] if template else None,
                'contract_enabled': bool(contract and contract['enabled']) if contract else False}

    def _eligible(self, inst, pod_uid):
        """Whether the current instance may accept a newly migrated request."""
        if not inst or not inst['installed'] or not inst['handshaken']:
            return False
        if not inst['accepted']:
            return False
        if inst['release_status'] != 'compatible':
            return False
        if inst['template_status'] != 'accepted' or not inst['contract_enabled']:
            return False
        if not inst['categories']:
            return False
        latest = self.db.execute('''SELECT * FROM endpoint_decisions WHERE pod_uid=?
            ORDER BY sequence DESC LIMIT 1''', (pod_uid,)).fetchone()
        return not latest or latest['status'] != 'withdrawn'

    def current(self, service):
        """Legacy per-service readiness, unchanged by the new contract."""
        promise = self.db.execute('SELECT * FROM services WHERE id=?', (service,)).fetchone()
        if not promise:
            raise MeshError('service promise missing')
        members = self.db.execute('SELECT * FROM service_members WHERE service=? ORDER BY pod_uid',
                                  (service,)).fetchall()
        ready = []
        unready = {}
        for member in members:
            pod = member['pod_uid']
            latest = self.db.execute('SELECT * FROM endpoint_decisions WHERE pod_uid=? ORDER BY sequence DESC LIMIT 1',
                                     (pod,)).fetchone()
            receipt = self.db.execute('SELECT * FROM pod_proxy_receipts WHERE pod_uid=? ORDER BY generation DESC LIMIT 1',
                                      (pod,)).fetchone()
            release = self.db.execute('SELECT status FROM proxy_releases WHERE release_id=? AND generation=?',
                                      (receipt['release_id'], receipt['generation'])).fetchone() if receipt else None
            template = self.db.execute('SELECT * FROM pod_templates WHERE workload=? ORDER BY version DESC LIMIT 1',
                                       (member['workload'],)).fetchone()
            contract = self.db.execute('SELECT * FROM injection_contracts WHERE namespace=? ORDER BY version DESC LIMIT 1',
                                       (template['namespace'],)).fetchone() if template else None
            release_caps = self.db.execute('SELECT protocols FROM proxy_releases WHERE release_id=? AND generation=?',
                                           (receipt['release_id'], receipt['generation'])).fetchone() if receipt else None
            current_contract = bool(template and contract and contract['enabled'] and template['status'] == 'accepted'
                                    and template['security_context'] == contract['security_context']
                                    and release_caps and set(json.loads(contract['required_protocols'])) <= set(json.loads(release_caps['protocols'])))
            if latest and latest['status'] == 'published' and receipt and release and release['status'] == 'compatible' and latest['proxy_generation'] == receipt['generation'] and current_contract:
                ready.append(pod)
            else:
                unready[pod] = ('current contract or release invalid' if not current_contract
                                else latest['reason'] if latest else 'no endpoint evidence')
        return {'service': service, 'ready': ready, 'unready': unready, 'ready_count': len(ready),
                'minimum_ready': promise['minimum_ready'],
                'continuous': len(ready) >= promise['minimum_ready']}

    # ------------------------------------------------------------------
    # World model: real bindings plus committed reservations
    # ------------------------------------------------------------------
    def _binding_category(self, row, inst):
        """Reconcile a hosted binding with the instance's current categories."""
        if inst and row['category'] in inst['categories']:
            return row['category']
        if inst and inst['categories']:
            return sorted(inst['categories'])[0]
        return row['category']

    def _world(self):
        pods = {}

        def slot(pod):
            if pod not in pods:
                inst = self.instance(pod)
                pods[pod] = {'inst': inst,
                             'cap': inst['slots'] if inst else 0,
                             'eligible': self._eligible(inst, pod),
                             'categories': set(inst['categories']) if inst else set(),
                             'bindings': [], 'reservations': [],
                             'occ': 0, 'used_slots': set()}
            return pods[pod]

        for instance in self.host.host_instances():
            slot(instance['pod_uid'])
        for row in self.host.host_bindings():
            info = slot(row['pod_uid'])
            info['bindings'].append(row)
            info['occ'] += 1
            info['used_slots'].add(row['slot'])
        # A planned migration whose destination has not been applied yet is a
        # reservation: it holds the slot but is not traffic.  Once the host
        # applied it, the identical binding above already counts as real.
        bound = {(binding['pod_uid'], binding['service'], binding['slot'])
                 for binding in self.host.host_bindings()}
        for row in self.db.execute(
                '''SELECT * FROM migrations WHERE status='planned' ORDER BY joint_id,rank,plan_id'''):
            if (row['target_pod'], row['service'], row['slot']) in bound:
                continue
            info = slot(row['target_pod'])
            info['reservations'].append(row)
            info['occ'] += 1
            info['used_slots'].add(row['slot'])
        for row in self.db.execute('SELECT DISTINCT service,pod_uid FROM service_members'):
            slot(row['pod_uid'])
        return pods

    def _coverage(self, pods, service, excluded=frozenset()):
        counts = Counter()
        for pod, info in pods.items():
            if pod in excluded:
                continue
            for row in info['bindings']:
                if row['service'] == service:
                    counts[self._binding_category(row, info['inst'])] += 1
            for row in info['reservations']:
                if row['service'] == service:
                    counts[row['category']] += 1
        return counts

    def _affected(self, pods, targeted, requested):
        affected = set(requested)
        for pod in targeted:
            for row in pods.get(pod, {}).get('bindings', []):
                affected.add(row['service'])
            for row in pods.get(pod, {}).get('reservations', []):
                affected.add(row['service'])
        return sorted(affected)

    def _lost_units(self, pods, targeted):
        """One unit per real binding or reservation that the upgrade removes."""
        units = []
        for pod in sorted(targeted):
            info = pods.get(pod)
            if not info:
                continue
            for row in sorted(info['bindings'], key=lambda r: (r['service'], r['slot'])):
                units.append({'service': row['service'],
                              'request_category': row['request_category'],
                              'category': self._binding_category(row, info['inst']),
                              'source_pod': pod, 'source_slot': row['slot']})
            for row in sorted(info['reservations'], key=lambda r: (r['service'], r['rank'])):
                units.append({'service': row['service'],
                              'request_category': row['request_category'],
                              'category': row['category'],
                              'source_pod': pod, 'source_slot': row['slot']})
        return units

    # ------------------------------------------------------------------
    # Allocation
    # ------------------------------------------------------------------
    def _allocate_units(self, units, pods, excluded):
        """Assign every unit to a free slot on an eligible, serving instance."""
        candidates = {}
        for pod, info in pods.items():
            if pod in excluded or not info['eligible']:
                continue
            free = info['cap'] - info['occ']
            if free > 0:
                candidates[pod] = free
        order = sorted(range(len(units)),
                       key=lambda index: (sum(1 for pod in candidates
                                              if units[index]['category'] in pods[pod]['categories']),
                                          units[index]['category'], units[index]['service']))
        free = dict(candidates)
        assignment = [None] * len(units)
        failure = {'remaining': Counter(), 'demanded': Counter()}
        for unit in units:
            failure['demanded'][unit['category']] += 1
        # ``remaining`` accumulates for every dead-end combination tried; only
        # the deepest dead end is meaningful, so keep it per category.
        deepest = [0, Counter()]

        def place(position):
            if position == len(order):
                return True
            index = order[position]
            unit = units[index]
            options = [pod for pod in sorted(candidates)
                       if free[pod] > 0 and unit['category'] in pods[pod]['categories']]
            if not options:
                if position + 1 > deepest[0]:
                    deepest[0] = position + 1
                deepest[1][unit['category']] += 1
                return False
            # Least-room-first keeps broadly capable proxies available, but
            # every option is tried because a local fit may dead-end later.
            # Symmetric slots (same Pod, same category, equal free room) are
            # tried once, which keeps the search bounded at the contract size.
            options.sort(key=lambda pod: (free[pod], pod))
            tried = set()
            for pod in options:
                signature = (pod, unit['category'], free[pod])
                if signature in tried:
                    continue
                tried.add(signature)
                free[pod] -= 1
                assignment[index] = {'pod': pod, 'category': unit['category']}
                if place(position + 1):
                    return True
                assignment[index] = None
                free[pod] += 1
            return False

        if place(0):
            return assignment, None
        failure['remaining'] = deepest[1] if deepest[0] == len(units) else Counter()
        return None, failure

    def _plan(self, specs, world=None):
        """Evaluate one (possibly partial) set of upgrade waves."""
        world = world or self._world()
        targeted = set()
        for spec in specs:
            targeted.update(spec['targets'])
        requested = {spec['service'] for spec in specs}
        affected = self._affected(world, targeted, requested)
        units = self._lost_units(world, targeted)
        shortfall = {}
        for service in affected:
            needs = self._service_needs(service)
            covered = self._coverage(world, service, excluded=targeted)
            removed = Counter(unit['category'] for unit in units if unit['service'] == service)
            if '*' in needs:
                have = sum(covered.values()) + sum(removed.values())
                if have < needs['*']:
                    shortfall.setdefault('services', {})[service] = {'any': needs['*'] - have}
            else:
                for category, count in needs.items():
                    have = covered.get(category, 0) + removed.get(category, 0)
                    if have < count:
                        shortfall.setdefault('services', {})[service] = {category: count - have}
        if shortfall:
            return {'ok': False, 'kind': 'promise', 'shortfall': shortfall,
                    'units': units, 'targeted': sorted(targeted)}
        assignment, failure = self._allocate_units(units, world, targeted)
        if assignment is None:
            limited = {}
            for pod, info in world.items():
                if pod in targeted or not info['eligible']:
                    continue
                free = info['cap'] - info['occ']
                if free > 0 or (info['cap'] and info['categories']):
                    limited[pod] = {'free_slots': max(0, free), 'capacity': info['cap'],
                                    'categories': sorted(info['categories'])}
            demand = Counter(unit['category'] for unit in units)
            # A category is individually uncovered only if even every free
            # slot of instances that serve it is not enough.  Otherwise the
            # shortage is the *sharing* of one instance across categories.
            reach = Counter()
            for pod, info in world.items():
                if pod in targeted or not info['eligible']:
                    continue
                free = max(0, info['cap'] - info['occ'])
                for category in info['categories']:
                    reach[category] += free
            uncovered = {category: count - reach.get(category, 0)
                         for category, count in demand.items()
                         if count > reach.get(category, 0)}
            free_total = sum(max(0, info['cap'] - info['occ']) for pod, info in world.items()
                             if pod not in targeted and info['eligible'])
            deficit = sum(demand.values()) - free_total
            shared = {}
            for pod, info in world.items():
                if pod in targeted or not info['eligible']:
                    continue
                free = max(0, info['cap'] - info['occ'])
                contended = sorted(info['categories'] & set(demand))
                if free and len(contended) > 1:
                    shared[pod] = {'free_slots': free, 'categories': contended}
            report = {'demanded': dict(demand), 'free_slots': free_total,
                      'limited_instances': limited}
            if uncovered:
                report['uncovered_by_category'] = uncovered
            if deficit > 0:
                report['deficit'] = deficit
            if shared:
                report['shared_instances'] = shared
            return {'ok': False, 'kind': 'shared', 'shortfall': report,
                    'units': units, 'targeted': sorted(targeted)}
        migrations = []
        for unit, place in zip(units, assignment):
            pod = place['pod']
            info = world[pod]
            slot = self._next_slot(info, {m['slot'] for m in migrations
                                          if m['target_pod'] == pod})
            migrations.append({'service': unit['service'],
                               'request_category': unit['request_category'],
                               'category': unit['category'],
                               'source_pod': unit['source_pod'],
                               'source_slot': unit['source_slot'],
                               'target_pod': pod, 'slot': slot})
            info['used_slots'].add(slot)
            info['occ'] += 1
        return {'ok': True, 'migrations': migrations, 'units': units,
                'targeted': sorted(targeted), 'affected': affected}

    @staticmethod
    def _next_slot(info, extra):
        used = set(info['used_slots']) | set(extra)
        for index in range(1, info['cap'] + 1):
            if index not in used:
                return index
        return info['cap']

    def _alternatives(self, specs):
        """Every feasible non-empty proper subset, offered without a pick."""
        alternatives = []
        for size in range(1, len(specs)):
            for subset in itertools.combinations(range(len(specs)), size):
                chosen = [specs[index] for index in subset]
                world = self._world()
                result = self._plan(chosen, world)
                if not result['ok']:
                    continue
                alternatives.append({
                    'waves': [spec['id'] for spec in chosen],
                    'services': [spec['service'] for spec in chosen],
                    'targets': {spec['service']: list(spec['targets']) for spec in chosen},
                    'plan': result['migrations'],
                    'summary': '; '.join(
                        f"{m['service']}: {m['category']} {m['source_pod']}->{m['target_pod']}"
                        for m in result['migrations']) or 'no traffic needs moving',
                    'choice': [spec['id'] for spec in chosen] if size == 1 else None,
                })
        return alternatives

    # ------------------------------------------------------------------
    # Joint admission
    # ------------------------------------------------------------------
    def _incoming_services(self, wave_ids, waves):
        if waves is not None:
            return {spec['service'] for spec in waves}
        if not wave_ids:
            return None
        services = set()
        for child in wave_ids:
            row = self.db.execute('SELECT service FROM rollout_waves WHERE id=?', (child,)).fetchone()
            if row is None:
                return None
            services.add(row['service'])
        return services

    def _resolve_specs(self, release_id, generation, wave_ids=None, waves=None):
        specs = []
        if waves is not None:
            for spec in waves:
                wave_id, service, targets = spec['id'], spec['service'], list(spec['targets'])
                if not self.db.execute('SELECT 1 FROM services WHERE id=?', (service,)).fetchone():
                    raise MeshError('service promise missing for wave')
                if not targets or len(targets) != len(set(targets)):
                    raise MeshError('wave targets are empty or repeated')
                if not set(targets) <= set(self.members(service)):
                    raise MeshError('wave targets not owned by service')
                old = self.db.execute('SELECT * FROM rollout_waves WHERE id=?', (wave_id,)).fetchone()
                if old:
                    if (old['service'], old['release_id'], old['generation'],
                            json.loads(old['targets'])) != (service, release_id, generation, targets):
                        raise MeshError('wave ID reused with different plan')
                else:
                    with self.db:
                        self.db.execute('INSERT INTO rollout_waves VALUES(?,?,?,?,?,?,?)',
                                        (wave_id, service, release_id, generation,
                                         json.dumps(targets), 'planned',
                                         'awaiting joint admission'))
                specs.append({'id': wave_id, 'service': service, 'targets': targets})
        else:
            for wave_id in wave_ids or []:
                row = self.db.execute('SELECT * FROM rollout_waves WHERE id=?', (wave_id,)).fetchone()
                if not row:
                    raise MeshError('unknown wave in joint request')
                if row['status'] == 'cancelled':
                    raise MeshError('cancelled wave cannot join an upgrade request')
                if (row['release_id'], row['generation']) != (release_id, generation):
                    raise MeshError('joint request mixes proxy generations')
                specs.append({'id': row['id'], 'service': row['service'],
                              'targets': json.loads(row['targets'])})
        if not specs:
            raise MeshError('joint request needs at least one wave')
        if len(specs) != len({spec['id'] for spec in specs}):
            raise MeshError('joint wave needs distinct child wave IDs')
        services = {spec['service'] for spec in specs}
        if len(services) > self.MAX_SERVICES:
            raise MeshError('joint request exceeds the service limit')
        pods = {pod for spec in specs for pod in spec['targets']}
        if len(pods) > self.MAX_PODS:
            raise MeshError('joint request exceeds the Pod limit')
        total = sum(sum(self._service_needs(service).values()) for service in services)
        if total > self.MAX_REQUIREMENTS:
            raise MeshError('joint request exceeds the slot requirement limit')
        release = self.db.execute('SELECT * FROM proxy_releases WHERE release_id=? AND generation=?',
                                  (release_id, generation)).fetchone()
        if not release or release['status'] != 'compatible':
            raise MeshError('proxy release not compatible for joint upgrade')
        return specs

    def propose_joint(self, wave_id, release_id, generation, wave_ids=None, waves=None,
                      choice=None):
        old = self.db.execute('SELECT * FROM joint_waves WHERE wave_id=?', (wave_id,)).fetchone()
        if old and not (old['status'] in ('blocked', 'cancelled') and choice is not None):
            incoming = self._incoming_services(wave_ids, waves)
            if incoming is not None and sorted(incoming) != json.loads(old['requested']):
                raise MeshError('joint wave ID reused with a different request')
            return self._joint_payload(old)
        if old:
            # Re-submitting a decided request with an explicit choice is a new
            # decision, not a replay; the superseded row is kept under a suffix.
            wave_id = f'{wave_id}#retry-{old["status"]}'
            previous = self.db.execute('SELECT * FROM joint_waves WHERE wave_id=?',
                                       (wave_id,)).fetchone()
            if previous:
                return self._joint_payload(previous)
        specs = self._resolve_specs(release_id, generation, wave_ids, waves)
        selected = None
        effective = specs
        if choice is not None:
            selected = self._parse_choice(choice, specs)
            effective = [spec for spec in specs if spec['id'] in selected]
        world = self._world()
        result = self._plan(effective, world)
        if result['ok']:
            status = 'admitted'
            reason = 'every promised requirement keeps an allocated shared slot'
            shortfall = {}
            alternatives = []
            migrations = self._commit(wave_id, effective, result['migrations'])
        else:
            status = 'blocked'
            reason = 'shared proxy capacity cannot cover every promised requirement'
            shortfall = result['shortfall']
            alternatives = self._alternatives(effective)
            migrations = []
        with self.db:
            self.db.execute('''INSERT INTO joint_waves
                (wave_id,status,reason,plan,shortfall,alternatives,shortfall_kind,
                 requested,choice,completed)
                VALUES(?,?,?,?,?,?,?,?,?,0)''',
                            (wave_id, status, reason, json.dumps(migrations),
                             json.dumps(shortfall), json.dumps(alternatives),
                             result.get('kind', ''),
                             json.dumps([spec['service'] for spec in specs]),
                             json.dumps(sorted(selected)) if selected is not None else None))
            for spec in specs:
                admitted = status == 'admitted' and spec in effective
                wave_status = 'admitted' if admitted else 'blocked'
                self.db.execute('UPDATE rollout_waves SET status=?,reason=? WHERE id=?',
                                (wave_status, reason, spec['id']))
                self.db.execute('''INSERT INTO capacity_decisions
                    (service,wave_id,ready_count,minimum_ready,status,evidence)
                    VALUES(?,?,?,?,?,?)''',
                                (spec['service'], spec['id'],
                                 len([m for m in migrations if m['service'] == spec['service']]),
                                 0, wave_status,
                                 json.dumps({'joint': wave_id, 'admitted': admitted,
                                             'plan': [m for m in migrations
                                                      if m['service'] == spec['service']]},
                                            sort_keys=True)))
        payload = self._joint_payload(self.db.execute(
            'SELECT * FROM joint_waves WHERE wave_id=?', (wave_id,)).fetchone())
        if selected is not None:
            payload['selected'] = sorted(selected)
        return payload

    def _commit(self, joint_id, specs, migrations):
        stored = []
        with self.db:
            for rank, migration in enumerate(migrations):
                plan_id = f'reserve:{joint_id}:{rank}'
                wave = next(spec for spec in specs if spec['service'] == migration['service'])
                inst = self.instance(migration['target_pod'])
                payload = {'install_id': f'install:{plan_id}',
                           'pod_uid': migration['target_pod'],
                           'workload': inst['workload'],
                           'release_id': inst['release_id'],
                           'generation': inst['generation'],
                           'bindings': [{'pod_uid': migration['target_pod'],
                                         'workload': inst['workload'],
                                         'service': migration['service'],
                                         'slot': migration['slot'],
                                         'request_category': migration['request_category'],
                                         'category': migration['category']}]}
                self.db.execute('''INSERT INTO migrations
                    (plan_id,joint_id,wave_id,service,request_category,category,slots,rank,
                     source_pod,source_slot,target_pod,slot,status,install_payload)
                    VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?,?)''',
                                (plan_id, joint_id, wave['id'], migration['service'],
                                 migration['request_category'], migration['category'], 1,
                                 rank, migration['source_pod'], migration['source_slot'],
                                 migration['target_pod'], migration['slot'], 'planned',
                                 json.dumps(payload, sort_keys=True)))
                stored.append({**migration, 'plan_id': plan_id,
                               'wave_id': wave['id'], 'status': 'planned'})
        return stored

    @staticmethod
    def _parse_choice(choice, specs):
        known = {spec['id'] for spec in specs}
        if isinstance(choice, dict):
            requested = sorted(choice)
        elif isinstance(choice, (list, tuple)) and all(isinstance(item, str) for item in choice):
            requested = sorted(choice)
        else:
            raise MeshError('choice must list admitted wave IDs')
        if not requested or not set(requested) <= known:
            raise MeshError('choice names a wave outside the joint request')
        return requested

    def _joint_payload(self, row):
        payload = {'status': row['status'], 'reason': row['reason'],
                   'wave_id': row['wave_id'], 'plan': json.loads(row['plan']),
                   'shortfall': json.loads(row['shortfall']),
                   'shortfall_kind': row['shortfall_kind'],
                   'alternatives': json.loads(row['alternatives']),
                   'requested': json.loads(row['requested']),
                   'completed': bool(row['completed'])}
        if row['choice']:
            payload['selected'] = json.loads(row['choice'])
        return payload

    # ------------------------------------------------------------------
    # Legacy single-service proposal
    # ------------------------------------------------------------------
    def propose(self, wave_id, service, release_id, generation, targets):
        old = self.db.execute('SELECT * FROM rollout_waves WHERE id=?', (wave_id,)).fetchone()
        if old:
            if (old['service'], old['release_id'], old['generation'], json.loads(old['targets'])) != \
                    (service, release_id, generation, targets):
                raise MeshError('wave ID reused with different plan')
            return {'status': old['status'], 'reason': old['reason']}
        current = self.current(service)
        reserved = set()
        for wave in self.db.execute('SELECT targets FROM rollout_waves WHERE service=? AND status="admitted"',
                                    (service,)):
            reserved.update(json.loads(wave['targets']))
        reserved_ready = reserved & set(current['ready'])
        release = self.db.execute('SELECT * FROM proxy_releases WHERE release_id=? AND generation=?',
                                  (release_id, generation)).fetchone()
        members = {r['pod_uid'] for r in self.db.execute(
            'SELECT pod_uid FROM service_members WHERE service=?', (service,))}
        if not release or release['status'] != 'compatible':
            status, reason = 'blocked', 'proxy release not compatible'
        elif not targets or len(targets) != len(set(targets)) or not set(targets) <= members:
            status, reason = 'blocked', 'wave targets not owned by service'
        elif current['ready_count'] - len((set(targets) | reserved_ready) & set(current['ready'])) < current['minimum_ready']:
            status, reason = 'blocked', 'rollout would break minimum service capacity'
        else:
            status, reason = 'admitted', 'capacity remains above service promise'
        with self.db:
            self.db.execute('INSERT INTO rollout_waves VALUES(?,?,?,?,?,?,?)',
                            (wave_id, service, release_id, generation, json.dumps(targets),
                             status, reason))
            self.db.execute('''INSERT INTO capacity_decisions
                (service,wave_id,ready_count,minimum_ready,status,evidence)
                VALUES(?,?,?,?,?,?)''',
                            (service, wave_id, current['ready_count'], current['minimum_ready'],
                             status, json.dumps({**current, 'reserved_ready': sorted(reserved_ready)},
                                                sort_keys=True)))
        return {'status': status, 'reason': reason, 'reserved_ready': sorted(reserved_ready),
                **current}

    # ------------------------------------------------------------------
    # Install submissions and host evidence
    # ------------------------------------------------------------------
    def install_plans(self, joint_id=None):
        """Control-plane install requests, submitted to the host separately."""
        if joint_id is None:
            rows = self.db.execute('SELECT * FROM migrations ORDER BY rank,plan_id').fetchall()
        else:
            rows = self.db.execute('SELECT * FROM migrations WHERE joint_id=? ORDER BY rank,plan_id',
                                   (joint_id,)).fetchall()
        return [json.loads(row['install_payload']) for row in rows if row['install_payload']]

    def submit(self, payload, deliver_receipt=True):
        """Submit one install to the host.

        ``deliver_receipt=False`` models an application that took effect while
        the control-plane receipt was lost: the host binding is real, the
        migration stays planned.
        """
        result = self.host.host_apply(payload['install_id'], payload['pod_uid'],
                                      payload['workload'], payload['release_id'],
                                      payload['generation'], payload['bindings'])
        if deliver_receipt:
            for binding in payload['bindings']:
                row = self.db.execute('''SELECT * FROM migrations
                    WHERE install_payload LIKE ? AND service=? AND status='planned' ''',
                                      (f'%{payload["install_id"]}%', binding['service'])).fetchone()
                if row:
                    with self.db:
                        self.db.execute('UPDATE migrations SET status=?,receipt=? WHERE plan_id=?',
                                        ('applied', json.dumps(result, sort_keys=True),
                                         row['plan_id']))
        return result

    def submit_all(self, joint_id, deliver_receipt=True):
        return [self.submit(payload, deliver_receipt)
                for payload in self.install_plans(joint_id)]

    def _host_binding(self, pod_uid, service, slot=None):
        for row in self.host.host_bindings(pod_uid):
            if row['service'] == service and (slot is None or row['slot'] == slot):
                return row
        return None

    def bind(self, joint_id):
        """Release sources only from real host evidence of applied targets."""
        joint = self.db.execute('SELECT * FROM joint_waves WHERE wave_id=?', (joint_id,)).fetchone()
        if not joint:
            raise MeshError('unknown joint wave')
        if joint['status'] == 'completed':
            return {'wave_id': joint_id, 'status': 'completed', 'migrations': []}
        if joint['status'] not in ('admitted', 'admitted-choice'):
            raise MeshError('only an admitted joint wave may bind')
        rows = self.db.execute('''SELECT * FROM migrations WHERE joint_id=?
            AND status IN ('planned','applied') ORDER BY rank,plan_id''', (joint_id,)).fetchall()
        results = []
        for row in rows:
            migration = dict(row)
            hosted = self._host_binding(migration['target_pod'], migration['service'],
                                        migration['slot'])
            if not hosted:
                results.append({'plan_id': migration['plan_id'], 'status': 'waiting',
                                'reason': 'destination is planned but not applied on the host'})
                continue
            inst = self.instance(migration['target_pod'])
            if not inst or hosted['category'] not in inst['categories']:
                results.append({'plan_id': migration['plan_id'], 'status': 'waiting',
                                'reason': 'hosted destination no longer matches the plan'})
                continue
            released = None
            source = migration['source_pod']
            if source and source != migration['target_pod']:
                original = self._host_binding(source, migration['service'],
                                              migration['source_slot'])
                if original:
                    payload = {'install_id': original['install_id'],
                               'pod_uid': original['pod_uid'],
                               'generation': original['generation'],
                               'service': original['service'],
                               'category': original['category'],
                               'slot': original['slot']}
                    self.host.host_release(**payload)
                    released = payload
            with self.db:
                self.db.execute('''UPDATE migrations SET status=?,release_payload=?,receipt=?
                    WHERE plan_id=?''',
                                ('bound',
                                 json.dumps(released, sort_keys=True) if released else None,
                                 json.dumps({'binding': hosted}, sort_keys=True),
                                 migration['plan_id']))
            results.append({'plan_id': migration['plan_id'], 'status': 'bound',
                            'service': migration['service'],
                            'target_pod': migration['target_pod'], 'released': released})
        if results and all(item['status'] == 'bound' for item in results):
            self._finish(joint_id)
        return {'wave_id': joint_id, 'status': 'bound', 'migrations': results}

    def _finish(self, joint_id):
        other = self.db.execute('''SELECT 1 FROM migrations WHERE joint_id=? AND status IN
            ('planned','applying','applied','stranded') LIMIT 1''', (joint_id,)).fetchone()
        if other:
            return False
        with self.db:
            self.db.execute("UPDATE joint_waves SET completed=1,status='completed' WHERE wave_id=?",
                            (joint_id,))
        return True

    def cancel(self, wave_id):
        """Stop the upgrade intent.  Applied bindings remain real facts."""
        joint = self.db.execute('SELECT * FROM joint_waves WHERE wave_id=?', (wave_id,)).fetchone()
        if joint:
            return self._cancel_joint(wave_id)
        wave = self.db.execute('SELECT * FROM rollout_waves WHERE id=?', (wave_id,)).fetchone()
        if not wave:
            raise MeshError('unknown wave')
        if wave['status'] == 'cancelled':
            return {'status': 'cancelled', 'wave_id': wave_id}
        has_effect = self.db.execute('SELECT 1 FROM migrations WHERE wave_id=? LIMIT 1',
                                     (wave_id,)).fetchone()
        if wave['status'] != 'admitted' and not has_effect:
            raise MeshError('only admitted wave may be cancelled')
        with self.db:
            self.db.execute("UPDATE rollout_waves SET status='cancelled', "
                            "reason='operator released reservation' WHERE id=?", (wave_id,))
            self.db.execute('''UPDATE migrations SET status='cancelled'
                WHERE wave_id=? AND status IN ('planned','applying')''', (wave_id,))
            self.db.execute('''UPDATE migrations SET status='stranded'
                WHERE wave_id=? AND status IN ('applied','bound','releasing')''', (wave_id,))
        return {'status': 'cancelled', 'wave_id': wave_id}

    def _cancel_joint(self, joint_id):
        joint = self.db.execute('SELECT * FROM joint_waves WHERE wave_id=?', (joint_id,)).fetchone()
        if joint['status'] == 'cancelled':
            return self._joint_payload(joint)
        waves = [row['id'] for row in self.db.execute(
            'SELECT id FROM rollout_waves WHERE id IN '
            '(SELECT wave_id FROM migrations WHERE joint_id=?)', (joint_id,))]
        applied = [dict(row) for row in self.db.execute(
            "SELECT * FROM migrations WHERE joint_id=? AND status IN "
            "('applied','bound','releasing')", (joint_id,))]
        with self.db:
            self.db.execute("UPDATE joint_waves SET status='cancelled', "
                            "reason='operator stopped the upgrade intent' WHERE wave_id=?",
                            (joint_id,))
            self.db.execute('''UPDATE migrations SET status='cancelled'
                WHERE joint_id=? AND status IN ('planned','applying')''', (joint_id,))
            self.db.execute('''UPDATE migrations SET status='stranded'
                WHERE joint_id=? AND status IN ('applied','bound','releasing')''', (joint_id,))
            for child in waves:
                self.db.execute("UPDATE rollout_waves SET status='cancelled', "
                                "reason='joint upgrade intent cancelled' WHERE id=?", (child,))
        payload = self._joint_payload(self.db.execute(
            'SELECT * FROM joint_waves WHERE wave_id=?', (joint_id,)).fetchone())
        payload['still_applied'] = applied
        payload['note'] = 'applied traffic bindings remain until explicitly moved'
        return payload

    def move(self, joint_id, service, from_pod, to_pod):
        """Move a service's real binding onto a servable Pod.

        The destination is applied first; the old binding is released only
        after the host reports the destination as applied.
        """
        destination = self._host_binding(to_pod, service)
        if destination is None:
            inst = self.instance(to_pod)
            if not self._eligible(inst, to_pod):
                raise MeshError('destination Pod is not an eligible proxy instance')
            category = self._move_category(service, inst)
            if category not in inst['categories']:
                raise MeshError('destination Pod does not serve the service category')
            slots = {row['slot'] for row in self.host.host_bindings(to_pod)}
            slot = next((index for index in range(1, inst['slots'] + 1) if index not in slots),
                        None)
            if slot is None:
                raise MeshError('destination Pod has no free slot')
            install_id = f'move:{joint_id}:{service}:{from_pod}:{to_pod}:{slot}'
            self.host.host_apply(install_id, to_pod, inst['workload'], inst['release_id'],
                                 inst['generation'],
                                 [{'pod_uid': to_pod, 'workload': inst['workload'],
                                   'service': service, 'slot': slot,
                                   'request_category': category, 'category': category}])
            destination = self._host_binding(to_pod, service, slot)
        if destination is None:
            raise MeshError('destination binding did not become real on the host')
        original = self._host_binding(from_pod, service)
        released = None
        if original is not None:
            payload = {'install_id': original['install_id'], 'pod_uid': original['pod_uid'],
                       'generation': original['generation'], 'service': original['service'],
                       'category': original['category'], 'slot': original['slot']}
            self.host.host_release(**payload)
            released = payload
        with self.db:
            self.db.execute('''UPDATE migrations SET status='moved'
                WHERE service=? AND target_pod=? AND status IN
                ('stranded','cancelled','bound','applied')''', (service, from_pod))
            self.db.execute('UPDATE rollout_waves SET status=\'completed\', '
                            'reason=\'service moved back to a servable Pod\' WHERE id IN '
                            '(SELECT wave_id FROM migrations WHERE service=? AND target_pod=?)',
                            (service, from_pod))
        return {'status': 'moved', 'service': service, 'from_pod': from_pod,
                'to_pod': to_pod, 'released': released}

    def _move_category(self, service, inst):
        for category in sorted(self._service_needs(service)):
            if category != '*' and category in inst['categories']:
                return category
        for row in self.host.host_bindings():
            if row['service'] == service and row['category'] in inst['categories']:
                return row['category']
        if inst['categories']:
            return sorted(inst['categories'])[0]
        raise MeshError('destination Pod has no accepted category')

    def host_query(self, pod_uid=None, service=None):
        """Read the actually applied bindings, never the control-plane plan."""
        return self.host.host_query(pod_uid, service)

    def refresh(self):
        """Re-read the host database so a second connection sees new commits."""
        self.host.db.commit()

    # ------------------------------------------------------------------
    # Audit
    # ------------------------------------------------------------------
    def audit(self, service):
        current = self.current(service)
        history = [dict(row) for row in self.db.execute(
            'SELECT * FROM capacity_decisions WHERE service=? ORDER BY id', (service,))]
        return {'current': current, 'requirements': self.requirements(service),
                'history': history}
