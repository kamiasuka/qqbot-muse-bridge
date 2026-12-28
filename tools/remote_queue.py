#!/usr/bin/env python3
"""Talk to the QQ bridge queue on the bridge server via SSH key.

Commands: count | wait [secs] | peek | list | reply <file> (text on stdin)
          proactive [--numbered] (text on stdin) | status

Configuration via environment (never hard-code secrets):
  QQ_BRIDGE_HOST       bridge server host/IP (required)
  QQ_BRIDGE_USER       SSH user (default: root)
  QQ_BRIDGE_PORT       SSH port (default: 22)
  QQ_BRIDGE_KEY        SSH private key path (default: ~/.ssh/id_ed25519)
  QQ_BRIDGE_DIR        bridge install dir (default: /app/qqbot-muse)
  QQ_BRIDGE_RUN_USER   user that owns the bridge (default: openclaw)
  QQ_BRIDGE_PROXY      optional http proxy URL for the SSH CONNECT
"""
import os, sys, json, socket, base64
from pathlib import Path
from urllib.parse import urlparse, unquote
import paramiko

HOST=os.environ.get('QQ_BRIDGE_HOST','')
USER=os.environ.get('QQ_BRIDGE_USER','root')
PORT=int(os.environ.get('QQ_BRIDGE_PORT','22'))
KEY=os.environ.get('QQ_BRIDGE_KEY',str(Path.home()/'.ssh/id_ed25519'))
BASE=os.environ.get('QQ_BRIDGE_DIR','/app/qqbot-muse')
RUN_USER=os.environ.get('QQ_BRIDGE_RUN_USER','openclaw')

def proxy_socket(host,port):
    proxy=os.environ.get('QQ_BRIDGE_PROXY') or os.environ.get('https_proxy') or os.environ.get('HTTPS_PROXY')
    if not proxy:
        return socket.create_connection((host,port),timeout=30)
    u=urlparse(proxy)
    sock=socket.create_connection((u.hostname,u.port or 3128),timeout=30)
    req=f"CONNECT {host}:{port} HTTP/1.1\r\nHost: {host}:{port}\r\n"
    if u.username:
        cred=base64.b64encode(f"{unquote(u.username)}:{unquote(u.password or '')}".encode()).decode()
        req+=f"Proxy-Authorization: Basic {cred}\r\n"
    req+="\r\n"
    sock.sendall(req.encode())
    buf=b''
    while b'\r\n\r\n' not in buf:
        chunk=sock.recv(4096)
        if not chunk: raise RuntimeError('proxy CONNECT closed')
        buf+=chunk
    if b' 200 ' not in buf.split(b'\r\n')[0]:
        raise RuntimeError('proxy CONNECT failed: '+buf.split(b'\r\n')[0].decode(errors='replace'))
    return sock

class _M:
    @staticmethod
    def run(client,cmd,timeout=60):
        cmd=cmd.replace('{BASE}',BASE).replace('{RUN_USER}',RUN_USER)
        stdin,stdout,stderr=client.exec_command(cmd,timeout=timeout)
        out=stdout.read().decode(errors='replace')
        err=stderr.read().decode(errors='replace')
        return stdout.channel.recv_exit_status(),out,err
m=_M()

def connect_key():
    client=paramiko.SSHClient()
    client.set_missing_host_key_policy(paramiko.AutoAddPolicy())
    sock=proxy_socket(HOST,PORT)
    client.connect(HOST,port=PORT,username=USER,key_filename=KEY,
                   sock=sock,timeout=60,auth_timeout=60,banner_timeout=60,look_for_keys=False,allow_agent=False)
    return client

def main():
    if not HOST: sys.exit('QQ_BRIDGE_HOST not set')
    cmd=sys.argv[1] if len(sys.argv)>1 else 'count'
    c=connect_key()
    try:
        if cmd=='count':
            code,out,err=m.run(c,"find {BASE}/queue/pending -maxdepth 1 -name '*.json' 2>/dev/null | wc -l",timeout=60)
            print(out.strip() or '0')
        elif cmd=='wait':
            secs=int(sys.argv[2]) if len(sys.argv)>2 else 240
            remote="import time,glob,os,json\nBASE='{BASE}/queue'\ndead=[]\nfor f in glob.glob(BASE+'/processing/*.json'):\n    if time.time()-os.path.getmtime(f)>300:\n        try:\n            d=json.load(open(f)); d['attempts']=int(d.get('attempts',0))+1\n            if d['attempts']>=3:\n                json.dump(d,open(f,'w'),ensure_ascii=False)\n                os.rename(f,BASE+'/failed/'+os.path.basename(f)); dead.append(os.path.basename(f))\n            else:\n                json.dump(d,open(f,'w'),ensure_ascii=False)\n                os.rename(f,BASE+'/pending/'+os.path.basename(f))\n        except Exception: pass\nend=time.time()+%d\nwhile time.time()<end:\n    fs=sorted(glob.glob(BASE+'/pending/*.json'))\n    busy=[f for f in glob.glob(BASE+'/processing/*.json') if time.time()-os.path.getmtime(f)<180]\n    if fs and not busy: break\n    if dead and not fs: break\n    time.sleep(0.5)\nmsgs=[]\nbusy=[f for f in glob.glob(BASE+'/processing/*.json') if time.time()-os.path.getmtime(f)<180]\nif not busy:\n    for f in sorted(glob.glob(BASE+'/pending/*.json')):\n        dst=BASE+'/processing/'+os.path.basename(f)\n        try: os.rename(f,dst)\n        except Exception: continue\n        try: msgs.append({'file':os.path.basename(dst),'data':json.load(open(dst))})\n        except Exception: msgs.append({'file':os.path.basename(dst),'data':{}})\nhist=[]\ntry:\n    rows=[json.loads(l) for l in open('{BASE}/state/history.jsonl') if l.strip()]\n    hist=rows[-20:]\nexcept Exception: pass\nprint(json.dumps({'pending':len(msgs),'messages':msgs,'history':hist,'dead_letters':dead},ensure_ascii=False))\n" % secs
            code,out,err=m.run(c,"/usr/bin/python3 - <<'PYEOF'\n"+remote+"\nPYEOF",timeout=secs+60)
            print(out.strip() or '{"pending": 0, "messages": []}')
        elif cmd=='peek':
            code,out,err=m.run(c,"for f in {BASE}/queue/pending/*.json; do [ -e \"$f\" ] || continue; echo \"FILE:$f\"; cat \"$f\"; echo; done",timeout=60)
            msgs=[]; cur=None; buf=[]
            for line in out.splitlines():
                if line.startswith('FILE:'):
                    if cur: 
                        try: msgs.append({'file':Path(cur).name,'data':json.loads(''.join(buf))})
                        except Exception: msgs.append({'file':Path(cur).name,'data':{}})
                    cur=line[5:]; buf=[]
                else: buf.append(line)
            if cur:
                try: msgs.append({'file':Path(cur).name,'data':json.loads(''.join(buf))})
                except Exception: msgs.append({'file':Path(cur).name,'data':{}})
            print(json.dumps({'pending':len(msgs),'messages':msgs},ensure_ascii=False))
        elif cmd=='list':
            code,out,err=m.run(c,"for f in {BASE}/queue/pending/*.json; do [ -e \"$f\" ] || continue; echo \"FILE:$f\"; cat \"$f\"; echo; done",timeout=60)
            print(out)
        elif cmd=='reply':
            fname=Path(sys.argv[2]).name
            text=sys.stdin.read()
            # write reply text to remote temp file via sftp, then run send_reply as openclaw
            sftp=c.open_sftp()
            import secrets as _s; tmp=f'/tmp/qq-reply-{_s.token_hex(6)}.txt'
            with sftp.open(tmp,'w') as f: f.write(text)
            sftp.close()
            code,out,err=m.run(c,f"chown {RUN_USER}:{RUN_USER} {tmp} && P={BASE}/queue/processing/{fname}; [ -e $P ] || P={BASE}/queue/pending/{fname}; sudo -u {RUN_USER} /usr/bin/python3 {BASE}/send_reply.py $P --text-file {tmp}; rc=$?; rm -f {tmp}; exit $rc",timeout=120)
            print(out.strip()); 
            if code!=0: print(err.strip(),file=sys.stderr); sys.exit(code)
        elif cmd=='proactive':
            text=sys.stdin.read()
            sftp=c.open_sftp()
            import secrets as _s; tmp=f'/tmp/qq-proactive-{_s.token_hex(6)}.txt'
            with sftp.open(tmp,'w') as f: f.write(text)
            sftp.close()
            numbered=' --numbered' if '--numbered' in sys.argv else ''
            code,out,err=m.run(c,f"chown {RUN_USER}:{RUN_USER} {tmp} && sudo -u {RUN_USER} /usr/bin/python3 {BASE}/send_proactive.py --text-file {tmp}{numbered}; rc=$?; rm -f {tmp}; exit $rc",timeout=180)
            print(out.strip())
            if code!=0: print(err.strip(),file=sys.stderr); sys.exit(code)
        elif cmd=='status':
            code,out,err=m.run(c,"systemctl is-active qqbot-muse; journalctl -u qqbot-muse --since '10 minutes ago' --no-pager -o cat | tail -20",timeout=60)
            print(out)
        else:
            sys.exit(f'unknown command {cmd}')
    finally:
        c.close()
if __name__=='__main__': main()
