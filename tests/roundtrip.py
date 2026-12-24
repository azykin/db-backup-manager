"""Disposable end-to-end test. Run as an unprivileged user on Linux."""
from contextlib import ExitStack
from pathlib import Path
import json, os, shutil, random, secrets, subprocess, tempfile, time
from urllib.request import Request, urlopen

def wait(check, timeout=45):
    deadline=time.monotonic()+timeout
    while time.monotonic()<deadline:
        try:
            if check():
                return
        except OSError:
            pass
        time.sleep(.2)
    raise AssertionError("timed out")

def test(root,stack):
    pg, ch, s3, gateway, manager = random.sample(range(15500,34000),5)
    token=secrets.token_hex(18)
    storage={"S3_ACCESS_KEY":"testclient","S3_SECRET_KEY":secrets.token_hex(20)}
    auth={"Authorization":"Bearer "+token}
    def call(port,path,body=None,headers=auth,method=None):
        data=body.encode() if body is not None else None
        with urlopen(Request(f"http://127.0.0.1:{port}"+path,data=data,headers=headers,method=method),timeout=10) as r:
            return r.read()
    def api(path,body=None,method=None):
        return json.loads(call(manager,"/v1/"+path,body,method=method))
    def stop(p):
        if p.poll() is None:
            p.terminate()
            try:
                p.wait(12)
            except subprocess.TimeoutExpired:
                p.kill()
                p.wait()
    def launch(cmd,**env):
        p=subprocess.Popen(cmd,cwd=root,env={**os.environ,**env})
        stack.callback(stop,p)
        return p
    def sql(q):
        return call(ch,"/",q,{}).decode().strip()
    def psql(db,q):
        return subprocess.check_output(["psql","-X","-At","-v","ON_ERROR_STOP=1","-h","127.0.0.1","-p",str(pg),"-U","postgres","-d",db,"-c",q]).decode().strip()
    chconfig=root/"ch.xml"
    chconfig.write_text(f"""<clickhouse>
<logger><level>warning</level><console>true</console></logger>
<listen_host>127.0.0.1</listen_host><http_port>{ch}</http_port>
<path>{root}/ch/</path><tmp_path>{root}/ch/tmp/</tmp_path>
<users_config>{chconfig}</users_config>
<users><default><password></password><networks><ip>127.0.0.1</ip></networks><profile>default</profile><quota>default</quota></default></users>
<profiles><default><max_threads>3</max_threads><max_memory_usage>1000000000</max_memory_usage></default></profiles>
<quotas><default/></quotas><max_server_memory_usage>2000000000</max_server_memory_usage>
<background_schedule_pool_size>8</background_schedule_pool_size>
<background_message_broker_schedule_pool_size>2</background_message_broker_schedule_pool_size>
<background_distributed_schedule_pool_size>2</background_distributed_schedule_pool_size>
<background_buffer_flush_schedule_pool_size>2</background_buffer_flush_schedule_pool_size>
</clickhouse>""")
    launch(["clickhouse","server","--config-file",str(chconfig)])
    subprocess.run(["initdb","-D",str(root/"pg"),"--no-locale","-E","UTF8","-U","postgres","-A","trust"],check=True,stdout=subprocess.DEVNULL)
    launch(["postgres","-D",str(root/"pg"),"-h","127.0.0.1","-p",str(pg),"-k",""])
    wait(lambda:subprocess.run(["pg_isready","-U","postgres","-h","127.0.0.1","-p",str(pg)],stdout=subprocess.DEVNULL).returncode==0)
    wait(lambda:sql("SELECT 1")=="1")
    psql("postgres","CREATE DATABASE fixture")
    psql("fixture","CREATE TABLE demo AS SELECT n,md5(n::text) label FROM generate_series(1,10000) AS n")
    sql("CREATE DATABASE fixture")
    sql("CREATE TABLE fixture.demo (n UInt64) ENGINE=MergeTree ORDER BY n")
    sql("INSERT INTO fixture.demo SELECT number FROM numbers(10000)")
    data=root/"files"
    (data/"archives").mkdir(parents=True)
    env=dict(ADMIN_TOKEN=token,**storage)
    gwconfig={"connections":{"disk":{"provider":"local"}},"buckets":{"backups":{"connection":"disk","path":"archives"}}}
    launch([os.environ["GATEWAY_BINARY"]],**env,ADMIN_ADDR=f"127.0.0.1:{gateway}",S3_ADDR=f"127.0.0.1:{s3}",DATA_DIR=str(root/"gateway"),LOCAL_ROOT=str(data),GATEWAY_CONFIG_JSON=json.dumps(gwconfig))
    wait(lambda:json.loads(call(gateway,"/v1/status"))["buckets"].get("backups"))
    jobs=[{"id":"pg","retentionDays":1,"engine":"postgres","database":"fixture","host":"127.0.0.1","port":pg,"user":"postgres"},
          {"id":"ch","retentionDays":1,"engine":"clickhouse","database":"fixture","host":f"http://127.0.0.1:{ch}","user":"default"}]
    state=root/"manager"
    def start():
        proc=launch([os.environ["MANAGER_BINARY"]],**env,ADMIN_ADDR=f"127.0.0.1:{manager}",DATA_DIR=str(state),
                    S3_ENDPOINT=f"http://127.0.0.1:{s3}",S3_BUCKET="backups",BACKUP_CONFIG_JSON=json.dumps({"jobs":jobs}))
        wait(lambda:len(api("runs"))>=2 and all(r["state"] not in ("queued","running") for r in api("runs")))
        return proc
    def run(job,op,payload=None,state="succeeded"):
        r=api(f"jobs/{job}/{op}",json.dumps(payload or {}))
        wait(lambda:api("runs/"+r["id"])["state"] not in ("queued","running"),120)
        result=api("runs/"+r["id"])
        print(op,job,result,flush=True)
        assert result["state"]==state,result
        return result.get("archive")
    svc=start()
    pgid=run("pg","full")
    chbase=run("ch","full")
    sql("INSERT INTO fixture.demo SELECT number+10000 FROM numbers(2500)")
    chid=run("ch","diff")
    assert api("jobs/ch/archives")[0]["base"]==chbase
    files=data/"archives/archives"
    for f in (files/"ch").rglob(".backup"):
        assert storage["S3_SECRET_KEY"].encode() not in f.read_bytes()
    stop(svc)
    for f in state.glob("catalog.db*"):
        f.unlink()
    files=data/"archives/archives"
    old="20010101T000000.000000000Z-full-aaaaaaaaaaaaaaaa"
    oldpath=files/"pg"/old
    shutil.copytree(files/"pg"/pgid,oldpath)
    manifest=json.loads((oldpath/"manifest.json").read_text())
    manifest.update(id=old,time="2001-01-01T00:00:00Z")
    (oldpath/"manifest.json").write_text(json.dumps(manifest))
    (files/"pg"/pgid/"manifest.json").unlink()
    (files/"ch"/chbase/"manifest.json").unlink()
    start()
    print("recovery",api("runs"),flush=True)
    assert api("jobs/pg/archives")[0]["recovered"]
    assert api("jobs/ch/archives")[1]["recovered"]
    assert oldpath.exists()
    assert "secretKey" not in api("config")["storage"]
    assert len(api("jobs/ch/archives"))==2
    run("pg","restore",{"archive":pgid,"target":"restored"})
    run("pg","restore",{"archive":pgid,"target":"restored"},"failed")
    assert psql("restored","SELECT count(*),sum(n),bool_and(label=md5(n::text)) FROM demo")=="10000|50005000|t"
    run("ch","restore",{"archive":chid,"target":"restored"})
    assert sql("SELECT count(),sum(n) FROM restored.demo")=="12500\t78118750"
    print("PASS database contents after loss of SQLite and PostgreSQL sidecar",flush=True)
    fresh=run("pg","full")
    assert not (oldpath/"database.dump.zst").exists()
    assert (files/"pg"/pgid/"database.dump.zst").exists()
    f=files/"pg"/fresh/"database.dump.zst"
    b=f.read_bytes()
    f.write_bytes(b[:-1]+bytes([b[-1]^1]))
    run("pg","restore",{"archive":fresh,"target":"damaged"},"failed")
    assert psql("postgres","SELECT count(*) FROM pg_database WHERE datname='damaged'")=="0"
    print("PASS retention and damage detection")
    (files/"ch"/chid/"manifest.json").unlink()
    run("ch","reindex",state="failed")
    run("ch","full",state="warning")
    assert (files/"ch"/chbase/"native/.backup").exists()
    print("PASS missing manifest blocks automatic cleanup",flush=True)

if __name__=="__main__":
    with tempfile.TemporaryDirectory() as d, ExitStack() as stack:
        test(Path(d),stack)
