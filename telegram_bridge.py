"""Telegram polling bridge: persistent FIFO and explicit n8n acknowledgement.
Python 3.9+, standard library only; macOS/Linux.
"""
import argparse
import base64
import fcntl
import getpass
import json
import os
import sqlite3
import time
import urllib.error
import urllib.request
from pathlib import Path


class ApiError(Exception):
    pass


class InvalidVoice(Exception):
    pass


class Queue:
    def __init__(self, path):
        path.touch(mode=0o600, exist_ok=True)
        os.chmod(path, 0o600)
        self.db = sqlite3.connect(str(path))
        self.db.execute('PRAGMA journal_mode=WAL')
        self.db.execute('PRAGMA synchronous=FULL')
        self.db.executescript('''
            CREATE TABLE IF NOT EXISTS meta(key TEXT PRIMARY KEY, value INTEGER NOT NULL);
            CREATE TABLE IF NOT EXISTS pending(
                update_id INTEGER PRIMARY KEY, payload TEXT NOT NULL,
                attempts INTEGER NOT NULL DEFAULT 0, next_try REAL NOT NULL DEFAULT 0
            );
        ''')

    def offset(self):
        row = self.db.execute("SELECT value FROM meta WHERE key='offset'").fetchone()
        seen = self.db.execute("SELECT value FROM meta WHERE key='last_seen'").fetchone()
        # Telegram may choose a new random update ID after a week without updates.
        if seen and time.time() - seen[0] >= 6 * 86400:
            return 0
        return row[0] if row else 0

    def ingest(self, updates):
        # Save all supported updates and cursor together before acknowledging Telegram.
        with self.db:
            offset = self.offset()
            for update in sorted(updates, key=lambda x: x['update_id']):
                uid = update['update_id']
                msg = update.get('message', {})
                text = msg.get('text') or ''
                if msg.get('chat', {}).get('type') == 'private' and (
                    msg.get('voice') or (text and not text.startswith('/'))
                ):
                    self.db.execute('INSERT OR IGNORE INTO pending(update_id,payload) VALUES(?,?)',
                                    (uid, json.dumps(update, ensure_ascii=False)))
                offset = max(offset, uid + 1)
            self.db.execute("INSERT INTO meta VALUES('offset',?) ON CONFLICT(key) DO UPDATE SET value=excluded.value", (offset,))
            if updates:
                self.db.execute("INSERT INTO meta VALUES('last_seen',?) ON CONFLICT(key) DO UPDATE SET value=excluded.value", (int(time.time()),))

    def first(self):
        return self.db.execute('SELECT update_id,payload,attempts,next_try FROM pending ORDER BY update_id LIMIT 1').fetchone()

    def save_payload(self, uid, payload):
        with self.db:
            self.db.execute('UPDATE pending SET payload=? WHERE update_id=?', (json.dumps(payload, ensure_ascii=False), uid))

    def fail(self, uid, attempts):
        delay = min(300, 3 * 2 ** min(attempts, 7))
        with self.db:
            self.db.execute('UPDATE pending SET attempts=?,next_try=? WHERE update_id=?', (attempts + 1,time.time()+delay,uid))
        return delay

    def done(self, uid):
        with self.db:
            self.db.execute('DELETE FROM pending WHERE update_id=?',(uid,))

    def count(self):
        return self.db.execute('SELECT COUNT(*) FROM pending').fetchone()[0]


def valid_ack(response, uid):
    if isinstance(response, list) and len(response) == 1:
        response = response[0]
    return isinstance(response, dict) and response.get('ok') is True and response.get('update_id') == uid


class Bridge:
    def __init__(self, token, config, webhook):
        self.token = token
        self.cf_token = config['token']
        self.api = f'https://api.telegram.org/bot{token}'
        self.cf_url = ('https://api.cloudflare.com/client/v4/accounts/' + config['account_id']
                       + '/ai/run/@cf/openai/whisper-large-v3-turbo')
        self.webhook = webhook

    def safe_error(self, err):
        msg = str(err)
        for secret in (self.token, self.cf_token):
            if secret:
                msg = msg.replace(secret, '[REDACTED]')
        return msg[:400]

    def request(self, stage, url, data, timeout=90, headers=None):
        req = urllib.request.Request(url, data=json.dumps(data).encode(),
                                     headers={'Content-Type':'application/json', **(headers or {})})
        try:
            with urllib.request.urlopen(req, timeout=timeout) as resp:
                raw = resp.read()
        except urllib.error.HTTPError as e:
            # Keep diagnostics useful without dumping request headers, tokens or lead contents.
            raise ApiError(f'{stage}: HTTP {e.code}') from None
        except (urllib.error.URLError, TimeoutError, OSError) as e:
            raise ApiError(f'{stage}: {type(e).__name__}') from None
        try:
            obj = json.loads(raw) if raw else {}
        except (ValueError, UnicodeError):
            raise ApiError(f'{stage}: non-JSON response') from None
        if isinstance(obj, dict) and (obj.get('ok') is False or obj.get('success') is False):
            raise ApiError(f'{stage}: API returned failure')
        return obj

    def tg(self, method, data, timeout=60):
        return self.request('Telegram '+method, self.api+'/'+method, data, timeout)

    def download_voice(self, voice):
        if voice.get('duration',0)>180 or voice.get('file_size',0)>5*1024*1024:
            raise InvalidVoice('Voice exceeds the 3-minute or 5-MB demo limit')
        f = self.tg('getFile', {'file_id':voice['file_id']})
        path = f['result']['file_path']
        try:
            with urllib.request.urlopen(f'https://api.telegram.org/file/bot{self.token}/{path}',timeout=60) as r:
                audio = r.read(5*1024*1024+1)
        except urllib.error.HTTPError as e:
            raise ApiError(f'Telegram audio download: HTTP {e.code}') from None
        except (urllib.error.URLError, TimeoutError, OSError) as e:
            raise ApiError(f'Telegram audio download: {type(e).__name__}') from None
        if len(audio)>5*1024*1024:
            raise InvalidVoice('Audio exceeds the 5-MB demo limit')
        return base64.b64encode(audio).decode()

    def transcribe(self, audio_b64):
        obj = self.request('Cloudflare Whisper',self.cf_url,{
            'audio':audio_b64, 'task':'transcribe','language':'ru','vad_filter':True
        },120,{'Authorization':'Bearer '+self.cf_token})
        text = obj.get('result',{}).get('text','').strip()
        if not text:
            raise InvalidVoice('No speech recognized')
        return text

    def process(self, queue, uid, payload):
        msg = payload['message']
        if msg.get('voice') and not msg.get('text') and not payload.get('_bridge_voice_rejected'):
            try:
                if '_bridge_audio' not in payload:
                    payload['_bridge_audio'] = self.download_voice(msg['voice'])
                    queue.save_payload(uid,payload)
                msg['text'] = self.transcribe(payload['_bridge_audio'])
                msg['input_type']='voice'
                payload.pop('_bridge_audio',None)
                queue.save_payload(uid,payload)
                print(f'Voice transcribed: update={uid}',flush=True)
            except InvalidVoice:
                payload['_bridge_voice_rejected']=True
                payload.pop('_bridge_audio',None)
                queue.save_payload(uid,payload)
        if payload.get('_bridge_voice_rejected'):
            self.tg('sendMessage',{'chat_id':msg['chat']['id'], 'text':'Не удалось распознать речь или голосовое слишком длинное. Отправьте текст либо короткое голосовое до 3 минут.'})
            return
        ack = self.request('n8n webhook', self.webhook, payload, timeout=180)
        if not valid_ack(ack,uid):
            raise ApiError('n8n webhook: missing matching acknowledgement; check workflow v2 and Executions')


def main():
    parser=argparse.ArgumentParser()
    parser.add_argument('--test',action='store_true',help='Use test webhook, stop after one acknowledged queued update')
    args=parser.parse_args()
    os.umask(0o077)
    folder=Path.home()/'.config/ai-lead-automation'
    folder.mkdir(mode=0o700,parents=True,exist_ok=True)
    config=json.loads((folder/'cloudflare.json').read_text())
    token=os.environ.get('TELEGRAM_BOT_TOKEN') or getpass.getpass('Telegram Bot Token: ').strip()
    if not token:
        raise SystemExit('Empty Telegram token')
    route='webhook-test' if args.test else 'webhook'
    bridge=Bridge(token,config,f'http://127.0.0.1:5678/{route}/telegram-leads')
    bot=bridge.tg('getMe',{})['result']
    lock=(folder/f"telegram-{bot['id']}.lock").open('a')
    try:
        fcntl.flock(lock,fcntl.LOCK_EX|fcntl.LOCK_NB)
    except BlockingIOError:
        raise SystemExit('Another Telegram bridge instance is already running')
    queue=Queue(folder/f"telegram-{bot['id']}.sqlite3")
    print('Connected: @'+bot['username'],flush=True)
    print(f'Cloudflare Whisper enabled | persistent queue: {queue.count()} pending',flush=True)
    print('Waiting for text and voice messages...',flush=True)
    try:
        while True:
            row=queue.first()
            if row and row[3]<=time.time():
                uid,raw,attempts,_=row
                try:
                    bridge.process(queue,uid,json.loads(raw))
                    queue.done(uid)
                    print(f'Delivered to n8n or handled: update={uid}, pending={queue.count()}',flush=True)
                    if args.test:
                        break
                    continue
                except Exception as e:
                    delay=queue.fail(uid,attempts)
                    print(f'Pending update={uid}: {bridge.safe_error(e)} | retry in {delay}s',flush=True)
            row=queue.first()
            timeout=25 if row is None else max(0,min(25,int(row[3]-time.time())))
            try:
                updates=bridge.tg('getUpdates',{'offset':queue.offset(),'timeout':timeout,'allowed_updates':['message']},timeout=timeout+15)['result']
                if updates:
                    queue.ingest(updates)
                elif timeout==0:
                    time.sleep(0.5)
            except Exception as e:
                print('Polling error:',bridge.safe_error(e),flush=True)
                time.sleep(3)
    except KeyboardInterrupt:
        print(f'\nStopped. Pending updates saved: {queue.count()}',flush=True)
    finally:
        queue.db.close()
        lock.close()


if __name__=='__main__':
    main()
