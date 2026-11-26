"""Run with Python 3: python docs/reference/verify_mirror_model.py [--wsl]
Uses a disposable, network-isolated Docker PostgreSQL instance. PG_IMAGE overrides the image.
The SQL below exercises the design contracts. It is not a production scheduler.
"""
import argparse
import os
from pathlib import Path
import subprocess
import time
from uuid import uuid4

parser = argparse.ArgumentParser(description=__doc__)
parser.add_argument("--wsl", action="store_true", help="use Docker in WSL Ubuntu")
args = parser.parse_args()
docker = (["wsl", "-d", "Ubuntu", "--"] if args.wsl else []) + ["docker"]
name = "mirror-model-" + uuid4().hex[:12]
image = os.environ.get("PG_IMAGE", "pgvector/pgvector:pg16")
client = docker + ["exec", "-i", name, "psql", "-XqAt", "-U", "postgres", "-v", "ON_ERROR_STOP=1"]
setup = "SET search_path=mirror,public; SET statement_timeout='10s';\n"
task, successor, discover_a, discover_b, calc = [str(uuid4()) for _ in range(5)]

def query(statement, expect_error=None):
    r = subprocess.run(client, input=setup + statement, encoding="utf8", capture_output=True)
    if expect_error:
        assert r.returncode and expect_error in r.stderr, (r.stdout, r.stderr)
    elif r.returncode:
        raise RuntimeError(r.stderr)
    return r.stdout.strip()

def check(label, result, expected):
    assert result == expected, (label, result, expected)
    print(label, "=>", result, flush=True)

class Transaction:
    def __init__(self):
        self.p = subprocess.Popen(client, stdin=subprocess.PIPE, stdout=subprocess.PIPE, encoding="utf8")
        self.send(setup + "BEGIN;")

    def send(self, sql):
        self.p.stdin.write(sql + "\n")
        self.p.stdin.flush()

    def read(self, sql):
        self.send(sql + "\n\\echo READY")
        lines = []
        for line in self.p.stdout:
            if line.strip() == "READY":
                return "\n".join(lines)
            lines.append(line.strip())
        raise RuntimeError("psql ended unexpectedly")

    def finish(self):
        self.send("COMMIT;\n\\q")
        self.p.stdin.close()
        assert self.p.wait(timeout=15) == 0

def claim(who):
    return f"SELECT claim_project_fetch('{who}','test',interval '10 minutes');"

def owner(who, epoch, state):
    return f"task_id='{task}' AND state='{state}' AND owner_id='{who}' AND lease_epoch={epoch} AND lease_until>clock_timestamp()"

def attempt():
    # In this reduced contention test the host, lane and permit ledger are held constant.
    return """UPDATE rate_budgets SET tokens=tokens-1 WHERE scope='global' AND tokens>=1
              AND coalesce(cooldown_until,'-infinity')<=clock_timestamp() RETURNING tokens;"""

subprocess.run(docker + ["run", "--rm", "-d", "--network", "none", "--name", name,
    "-e", "POSTGRES_HOST_AUTH_METHOD=trust", image], check=True, stdout=subprocess.DEVNULL)
try:
    for _ in range(60):
        if subprocess.run(docker + ["exec", name, "pg_isready", "-h", "127.0.0.1", "-U", "postgres"],
                          capture_output=True).returncode == 0:
            break
        time.sleep(.25)
    query(Path(__file__).with_name("mirror-model.sql").read_text(encoding="utf-8-sig"))
    print("PostgreSQL", query("SHOW server_version"), flush=True)
    print("tables|views", query("""SELECT count(*) FILTER(WHERE table_type='BASE TABLE'),
        count(*) FILTER(WHERE table_type='VIEW') FROM information_schema.tables WHERE table_schema='mirror'"""))
    query(f"""INSERT INTO policies VALUES('fixed','{{}}',now()); INSERT INTO crawl_lanes VALUES('test',true,100,1,1);
    INSERT INTO worker_instances SELECT id::uuid,m,r,'test',now(),now(),2,false FROM
      (VALUES ('{discover_a}','machine-A','discover'),('{discover_b}','machine-B','discover'),('{calc}','machine-B','data_calc')) w(id,m,r);
    INSERT INTO crawl_state(project_id) VALUES(7);
    INSERT INTO crawl_tasks(task_id,kind,project_id,lane,policy_version,spec,due_at,ready_at,state)
      VALUES('{task}','project',7,'test','fixed','{{}}',now(),now(),'pending_fetch');""")
    first = Transaction()
    check("first scheduler claims", first.read(claim(discover_a)), task)
    check("second scheduler skips locked row", query(claim(discover_b)), "")
    first.finish()
    query(f"""INSERT INTO crawl_tasks(task_id,kind,project_id,lane,policy_version,spec,due_at,ready_at,state)
        VALUES('{successor}','project',7,'test','fixed','{{}}',now()-interval '1 minute',now(),'pending_fetch');""")
    check("other task for same project waits", query(claim(discover_b)), "")
    query(f"UPDATE crawl_tasks SET owns_slot=true,frozen_at=now() WHERE task_id='{successor}'", "one_owner_per_project")
    independent = str(uuid4())
    query(f"""INSERT INTO crawl_state(project_id) VALUES(8);
        INSERT INTO crawl_tasks(task_id,kind,project_id,lane,policy_version,spec,due_at,ready_at,state)
        VALUES('{independent}','project',8,'test','fixed','{{}}',now(),now(),'pending_fetch');""")
    check("busy 7 does not hide runnable 8",query(claim(discover_b)),independent)
    check("7 successor remains queued",query(f"SELECT state FROM crawl_tasks WHERE task_id='{successor}'"),"pending_fetch")

    parallel_tasks = [str(uuid4()),str(uuid4())]
    for project, ready_task in zip((9,10),parallel_tasks):
        query(f"""INSERT INTO crawl_state(project_id) VALUES({project});
            INSERT INTO crawl_tasks(task_id,kind,project_id,lane,policy_version,spec,due_at,ready_at,state)
            VALUES('{ready_task}','project',{project},'test','fixed','{{}}',now(),now(),'pending_fetch');""")
    held = Transaction()
    check("one ready project claimed in open transaction",held.read(claim(discover_a)),parallel_tasks[0])
    check("other worker can claim another ready project",query(claim(discover_b)),parallel_tasks[1])
    held.finish()

    run_id, intent_id = str(uuid4()), str(uuid4())
    query(f"""INSERT INTO runs(run_id,kind,policy_version,started_at,cutoff_at,manifest_sha256,expected_count)
        VALUES('{run_id}','manifest','fixed',now(),now()+interval '1 day',repeat('c',64),1);
        INSERT INTO task_intents(intent_id,task_id,digest,run_id,lane,reason,due_at,force_content,target)
        VALUES('{intent_id}','{task}',repeat('a',64),'{run_id}','test','initial',now(),false,'{{"project_id":7}}');""")
    def bind_sample(project):
        return f"""INSERT INTO run_samples(run_id,project_id,scheduled_at,stratum,intent_id)
            VALUES('{run_id}',{project},now(),'sample','{intent_id}') RETURNING project_id"""
    query(bind_sample(999), "sample_project_intent")
    check("sample 999 rejected",query("SELECT count(*) FROM run_samples"),"0")
    check("sample 7 accepted",query(bind_sample(7)),"7")
    query(f"UPDATE task_intents SET task_id='{independent}' WHERE intent_id='{intent_id}'","intent_project_task")
    check("sample and task stay on project 7",query("""SELECT s.project_id,t.project_id FROM run_samples s
        JOIN task_intents i USING(intent_id) JOIN crawl_tasks t USING(task_id)"""),"7|7")
    # Inject expiry and reclaim. Expiry resets the lease, not project occupancy.
    query(f"""UPDATE crawl_tasks SET lease_until=now()-interval '1 second' WHERE task_id='{task}';
      UPDATE crawl_tasks SET state='pending_fetch',owner_id=NULL,lease_until=NULL
      WHERE state='fetching' AND lease_until<=clock_timestamp();""")
    check("second worker takes over", query(claim(discover_b)), task)
    check("stale renewal", query("UPDATE crawl_tasks SET lease_until=now()+interval '1 minute' WHERE "
        + owner(discover_a,1,"fetching") + " RETURNING 1"), "")
    def accept(who, epoch):
        return f"""WITH accepted AS (UPDATE crawl_tasks SET state='pending_process',owner_id=NULL,lease_until=NULL
        WHERE {owner(who,epoch,'fetching')} RETURNING task_id,lease_epoch)
        INSERT INTO fetch_results SELECT task_id,lease_epoch,repeat('a',64),1,'{{}}',clock_timestamp(),2 FROM accepted RETURNING 1"""
    check("expired worker result rejected",query(accept(discover_a,1)),"")
    check("new worker result accepted",query(accept(discover_b,2)),"1")
    check("one durable result", query("SELECT count(*) FROM fetch_results"),"1")
    def take_process():
        return f"""UPDATE crawl_tasks SET state='processing',owner_id='{calc}',lease_until=now()+interval '10 minutes',
        lease_epoch=lease_epoch+1,process_attempts=process_attempts+1 WHERE task_id='{task}' AND state='pending_process'
        RETURNING lease_epoch"""
    check("processing epoch",query(take_process()),"3")
    query(f"""UPDATE crawl_tasks SET lease_until=now()-interval '1 second' WHERE task_id='{task}';
        UPDATE crawl_tasks SET state='pending_process',owner_id=NULL,lease_until=NULL
        WHERE state='processing' AND lease_until<=clock_timestamp()""")
    check("processing restart, same result",query(take_process()),"4")
    write_obs = f"""INSERT INTO observations(observation_id,project_id,observed_at,completed_at,lane,input_digest,result,error_code)
    VALUES('{task}',7,now(),now(),'test',repeat('a',64),'error','UPSTREAM_TIMEOUT');"""
    def process_submission(epoch, base="NULL", fault=""):
        identity = f"'{task}',7,'{calc}',{epoch},{base}"
        return f"""BEGIN;
            SELECT require_project_processing({identity});
            {write_obs}
            INSERT INTO processing_receipts VALUES('{task}',7,repeat('a',64),'{task}',now(),'failed','{{}}');
            {fault}
            SELECT settle_project_observation({identity},'failed','UPSTREAM_TIMEOUT');
            COMMIT;"""

    def processing_state():
        return query(f"""SELECT (SELECT count(*) FROM observations),(SELECT count(*) FROM processing_receipts),
            c.last_observation_id IS NULL,t.state,t.lease_epoch,t.owns_slot
            FROM crawl_state c JOIN crawl_tasks t USING(project_id) WHERE t.task_id='{task}'""")

    unchanged = "0|0|t|processing|4|t"
    query(process_submission(3), "PROCESS_LEASE_INVALID")
    check("old epoch cannot change observation, receipt, baseline or task",processing_state(),unchanged)
    query(process_submission(4,base=f"'{uuid4()}'"),"BASE_OBSERVATION_CONFLICT")
    check("changed baseline rejects entire submission",processing_state(),unchanged)
    query(process_submission(4,fault="SELECT 1/0;"),"division by zero")
    check("fault before settlement rolls back all writes",processing_state(),unchanged)
    force_expiry = f"UPDATE crawl_tasks SET lease_until=clock_timestamp() WHERE task_id='{task}';"
    query(process_submission(4,fault=force_expiry),"PROCESS_LEASE_INVALID")
    check("expiry during transaction rolls back all writes",processing_state(),unchanged)
    query(process_submission(4))
    check("current owner advances baseline and settles",processing_state(),"1|1|f|completed|4|f")
    check("replay reads original receipt",query(f"""SELECT (SELECT count(*) FROM observations),quality,
        (SELECT fetch_attempts FROM crawl_tasks WHERE task_id='{task}'),(SELECT process_attempts FROM crawl_tasks WHERE task_id='{task}')
        FROM processing_receipts WHERE task_id='{task}'"""),"1|failed|2|2")
    check("stale empty observation baseline", query("UPDATE crawl_state SET last_observation_id=NULL WHERE project_id=7 AND last_observation_id IS NULL RETURNING 1"), "")
    check("successor can now claim",query(claim(discover_b)),successor)
    query("INSERT INTO rate_budgets VALUES('global',1,1,1,1,now(),NULL)")
    a = Transaction()
    check("last token to first session",a.read(attempt()),"0")
    b = Transaction()
    b.send("SET application_name='mirror-budget-check';")
    b.send(attempt())
    for _ in range(30):
        if query("SELECT count(*) FROM pg_stat_activity WHERE application_name='mirror-budget-check' AND wait_event_type='Lock'") == "1":
            break
    else:
        raise AssertionError("second session did not contend for the budget")
    a.finish()
    check("second grant after first commit",b.read("SELECT 'done';"),"done")
    b.finish()
    query("UPDATE rate_budgets SET tokens=1,cooldown_until=now()+interval '2 minutes'")
    check("new session observes shared cooldown",query(attempt()),"")
    query("""INSERT INTO projects VALUES(7,now());
    INSERT INTO blobs SELECT repeat(v,64),1,'stored',now() FROM (VALUES ('a'),('b')) s(v);
    INSERT INTO project_versions SELECT 7,digest,'sb3-json','parsed',now() FROM blobs;
    INSERT INTO metadata_snapshots VALUES(7,repeat('a',64),'{}');
    INSERT INTO attribute_snapshots(project_id,digest) VALUES(7,repeat('a',64));""")
    for minute,version in [(0,"a"),(10,"a"),(20,"b"),(30,"a"),(5,"b")]:
        query(f"""INSERT INTO observations(observation_id,project_id,observed_at,completed_at,lane,input_digest,
            result,file_state,version_id,meta_digest,attr_digest,views) VALUES(gen_random_uuid(),7,
            '2026-01-01 00:{minute:02d}Z',now(),'test',repeat('a',64),'ok','fetched',repeat('{version}',64),repeat('a',64),repeat('a',64),1)""")
    check("late history",query("SELECT string_agg(left(version_id,1),'' ORDER BY observed_at) FROM version_history"),"ababa")
    query("""INSERT INTO assets(md5,state) VALUES(repeat('1',32),'missing');
    INSERT INTO project_version_assets(project_id,version_id,name) VALUES(7,repeat('a',64),repeat('1',32)||'.svg');""")
    available = "SELECT complete FROM version_completeness WHERE version_id=repeat('a',64)"
    states = [query(available)]
    query("UPDATE assets SET state='stored',byte_size=1,verified_at=now()")
    states.append(query(available))
    query("UPDATE assets SET state='lost'")
    check("completeness after repair and loss",states+[query(available)],["f","t","f"])
    # Publish two events while the first transaction holds its write open.
    query("CREATE TABLE identity_control(seq bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY)")
    a = Transaction()
    check("identity assigned first", a.read("INSERT INTO identity_control DEFAULT VALUES RETURNING seq;"), "1")
    query("INSERT INTO identity_control DEFAULT VALUES")
    check("identity visible cursor",query("SELECT max(seq) FROM identity_control"),"2")
    a.finish()
    check("identity next page loses first event",query("SELECT seq FROM identity_control WHERE seq>2"),"")
    publish = """WITH next AS (UPDATE feed_clock SET last_seq=last_seq+1 RETURNING last_seq)
        INSERT INTO change_feed(seq,project_id,version_id,kind,observed_at)
        SELECT last_seq,7,repeat('a',64),'version.added',now() FROM next;"""
    a = Transaction()
    a.read(publish)
    b = Transaction()
    b.send("SET application_name='mirror-feed-check';")
    b.send(publish)
    for _ in range(30):
        if query("SELECT count(*) FROM pg_stat_activity WHERE application_name='mirror-feed-check' AND wait_event_type='Lock'") == "1":
            break
    else:
        raise AssertionError("second publisher did not wait")
    check("no premature cursor",query("SELECT seq FROM change_feed"),"")
    a.finish()
    b.finish()
    check("ordered feed",query("SELECT array_agg(seq ORDER BY seq) FROM change_feed"),"{1,2}")
finally:
    subprocess.run(docker + ["stop", "-t", "1", name], check=True, stdout=subprocess.DEVNULL)
