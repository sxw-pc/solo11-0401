import pathlib,sqlite3,tempfile,unittest,json
from mesh_window.mesh import MeshBook,MeshError
from mesh_window.capacity import ServiceWindow
from mesh_window.__main__ import run
import mesh_window

ROOT=pathlib.Path(__file__).resolve().parents[1]
print('IMPORTED_MODULE_FILE',mesh_window.__file__)

class WindowTests(unittest.TestCase):
    def setUp(self):
        self.temp=tempfile.TemporaryDirectory();self.addCleanup(self.temp.cleanup)
        self.db=sqlite3.connect(str(pathlib.Path(self.temp.name)/'state.sqlite'))
        self.addCleanup(self.db.close);self.db.row_factory=sqlite3.Row
        self.window=ServiceWindow(self.db);self.mesh=self.window.mesh
        self.mesh.contract('prod',1,True,{'http','grpc'},'restricted')
        self.mesh.template('orders',1,'prod',False,True,'restricted')
        self.mesh.release('proxy',1,{'http','grpc'},None,'prod')
        self.window.promise('orders',2,1)
    def pod(self,uid,at=10):
        self.mesh.receipt(uid,'orders','proxy',1,True,True)
        self.window.join('orders',uid,'orders',at)
        self.mesh.readiness(uid,True,True,False,at+1)
    def test_one_wave_admitted_second_wave_blocked_after_drain(self):
        for uid in ('p1','p2','p3'):self.pod(uid)
        first=self.window.propose('wave-1','orders','proxy',1,['p1'])
        self.assertEqual(first['status'],'admitted')
        self.mesh.readiness('p1',True,True,True,20)
        second=self.window.propose('wave-2','orders','proxy',1,['p2'])
        self.assertEqual(second['status'],'blocked')
        self.assertEqual(self.window.current('orders')['ready_count'],2)
        self.assertEqual(len(self.window.audit('orders')['history']),2)
    def test_manual_conflict_and_security_mismatch_excluded(self):
        self.assertEqual(self.mesh.template('manual',1,'prod',True,True,'restricted'),'rejected')
        self.assertEqual(self.mesh.template('unsafe',1,'prod',False,True,'privileged'),'rejected')
        with self.assertRaises(MeshError):self.mesh.receipt('bad','manual','proxy',1,True,True)
    def test_protocol_gap_and_predecessor_chain(self):
        self.assertEqual(self.mesh.release('proxy',2,{'http'},1,'prod'),'rejected')
        with self.assertRaises(MeshError):self.mesh.release('proxy',3,{'http','grpc'},2,'prod')
    def test_rollback_invalidates_latest_proxy_readiness(self):
        self.pod('p1');self.pod('p2')
        self.mesh.release('proxy',2,{'http','grpc'},1,'prod')
        self.mesh.receipt('p1','orders','proxy',2,True,True)
        self.assertEqual(self.mesh.readiness('p1',True,True,False,20).status,'published')
        self.mesh.rollback('proxy',2)
        self.assertEqual(self.window.current('orders')['ready_count'],1)
        self.assertEqual(self.mesh.readiness('p1',True,True,False,21).status,'withheld')
    def test_app_ready_without_proxy_handshake_not_counted(self):
        self.mesh.receipt('p1','orders','proxy',1,True,False)
        self.window.join('orders','p1','orders',10)
        self.assertEqual(self.mesh.readiness('p1',True,True,False,11).status,'withheld')
        self.assertEqual(self.window.current('orders')['ready_count'],0)
    def test_pod_uid_cannot_change_service_owner(self):
        self.pod('p1');self.window.promise('other',1,1)
        with self.assertRaises(MeshError):self.window.join('other','p1','orders',20)
    def test_fixtures_change_service_result(self):
        good=json.loads((ROOT/'examples/handoff-normal.json').read_text(encoding='utf8'))
        bad=json.loads((ROOT/'examples/handoff-failure.json').read_text(encoding='utf8'))
        good_result=run(str(pathlib.Path(self.temp.name)/'good.sqlite'),good)
        bad_result=run(str(pathlib.Path(self.temp.name)/'bad.sqlite'),bad)
        self.assertTrue(good_result['outcome']['current']['continuous'])
        self.assertFalse(bad_result['outcome']['current']['continuous'])
    def test_wave_identity_conflict(self):
        for uid in ('p1','p2','p3'):self.pod(uid)
        self.window.propose('w','orders','proxy',1,['p1'])
        with self.assertRaises(MeshError):self.window.propose('w','orders','proxy',1,['p2'])
    def test_new_contract_protocol_changes_capacity(self):
        self.pod('p1');self.pod('p2')
        self.assertTrue(self.window.current('orders')['continuous'])
        self.mesh.contract('prod',2,True,{'http','grpc','h2'},'restricted')
        self.assertFalse(self.window.current('orders')['continuous'])
        self.assertEqual(self.window.propose('wave','orders','proxy',1,['p1'])['status'],'blocked')
    def test_service_promise_version_changes_wave_result(self):
        for uid in ('p1','p2','p3'):self.pod(uid)
        self.assertEqual(self.window.propose('first','orders','proxy',1,['p1'])['status'],'admitted')
        self.window.promise('orders',3,2)
        self.assertEqual(self.window.propose('second','orders','proxy',1,['p1'])['status'],'blocked')
    def test_disabled_namespace_blocks_new_release_and_capacity(self):
        self.pod('p1');self.pod('p2')
        self.mesh.contract('prod',2,False,{'http','grpc'},'restricted')
        with self.assertRaises(MeshError):self.mesh.release('proxy',2,{'http','grpc'},1,'prod')
        self.assertFalse(self.window.current('orders')['continuous'])
    def test_pod_receipt_identity_cannot_switch_release(self):
        self.pod('p1')
        self.mesh.release('other',1,{'http','grpc'},None,'prod')
        with self.assertRaises(MeshError):self.mesh.receipt('p1','orders','other',1,True,True)
    def test_replaying_fixture_keeps_one_readiness_decision(self):
        scenario=json.loads((ROOT/'examples/handoff-normal.json').read_text(encoding='utf8'))
        path=str(pathlib.Path(self.temp.name)/'replay.sqlite')
        first=run(path,scenario);second=run(path,scenario)
        self.assertEqual(first,second)
        db=sqlite3.connect(path)
        try:self.assertEqual(db.execute('SELECT COUNT(*) FROM readiness_evidence').fetchone()[0],1)
        finally:db.close()
    def test_conflicting_event_id_is_rejected(self):
        path=str(pathlib.Path(self.temp.name)/'conflict.sqlite')
        event={'event_id':'same','kind':'promise','data':{'service':'orders','minimum_ready':1,'version':1}}
        run(path,{'events':[event]})
        with self.assertRaises(ValueError):run(path,{'events':[{**event,'data':{'service':'orders','minimum_ready':2,'version':1}}]})
    def test_two_unfinished_waves_cannot_spend_same_capacity(self):
        for uid in ('p1','p2','p3'):self.pod(uid)
        self.assertEqual(self.window.propose('wave-1','orders','proxy',1,['p1'])['status'],'admitted')
        self.assertEqual(self.window.propose('wave-2','orders','proxy',1,['p2'])['status'],'blocked')
        self.assertEqual(self.window.cancel('wave-1')['status'],'cancelled')
        self.assertEqual(self.window.propose('wave-3','orders','proxy',1,['p2'])['status'],'admitted')

if __name__=='__main__':unittest.main()
