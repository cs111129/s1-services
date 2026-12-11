#!/usr/bin/env python3
# 百度三连增强：无损放大(2x) -> 对比度增强 -> 清晰度增强
# 用法: python3 baidu_enhance.py <批次目录>
# 输出: <批次目录>/enh_snap_*.jpg (640x480)
import base64, json, os, sys, time, urllib.parse, urllib.request

ENV_FILE = '/root/.cloud-keys.env'
LOG = '/tmp/baidu_enh_auto.log'

def load_keys():
    key = os.environ.get('BAIDU_API_KEY', '')
    sec = os.environ.get('BAIDU_SECRET_KEY', '')
    if (not key or not sec) and os.path.exists(ENV_FILE):
        for line in open(ENV_FILE, encoding='utf-8', errors='ignore'):
            line = line.strip()
            if line.startswith('BAIDU_API_KEY='):
                key = line.split('=', 1)[1].strip().strip('"\'')
            elif line.startswith('BAIDU_SECRET_KEY='):
                sec = line.split('=', 1)[1].strip().strip('"\'')
    return key, sec

def log(msg):
    try:
        with open(LOG, 'a') as f:
            f.write('%s %s\n' % (time.strftime('%Y-%m-%d %H:%M:%S'), msg))
    except Exception:
        pass

def main():
    if len(sys.argv) < 2 or not os.path.isdir(sys.argv[1]):
        log('skip: bad dir')
        return
    D = sys.argv[1]
    key, sec = load_keys()
    if not key or not sec:
        log('skip %s: no baidu keys' % os.path.basename(D))
        return

    def token():
        u = ('https://aip.baidubce.com/oauth/2.0/token?grant_type=client_credentials'
             '&client_id=%s&client_secret=%s' % (key, sec))
        with urllib.request.urlopen(u, timeout=30) as r:
            return json.loads(r.read())['access_token']

    try:
        tk = token()
    except Exception as e:
        log('token fail %s: %s' % (os.path.basename(D), e))
        return

    import cv2
    import numpy as np

    def call(path, data):
        body = urllib.parse.urlencode({'image': base64.b64encode(data).decode()}).encode()
        req = urllib.request.Request('https://aip.baidubce.com' + path + '?access_token=' + tk,
                                     data=body, headers={'Content-Type': 'application/x-www-form-urlencoded'})
        for _ in range(4):
            try:
                with urllib.request.urlopen(req, timeout=120) as r:
                    j = json.loads(r.read())
                if j.get('image'):
                    return base64.b64decode(j['image'])
            except Exception:
                pass
            time.sleep(2)
        raise RuntimeError('call failed ' + path)

    files = sorted(f for f in os.listdir(D) if f.startswith('snap_') and f.endswith('.jpg'))
    if not files:
        log('skip %s: no frames' % os.path.basename(D))
        return
    t0 = time.time(); ok = 0
    for f in files:
        try:
            cur = open(os.path.join(D, f), 'rb').read()
            cur = call('/rest/2.0/image-process/v1/image_quality_enhance', cur)
            cur = call('/rest/2.0/image-process/v1/contrast_enhance', cur)
            cur = call('/rest/2.0/image-process/v1/image_definition_enhance', cur)
            img = cv2.imdecode(np.frombuffer(cur, np.uint8), cv2.IMREAD_COLOR)
            if img is None:
                continue
            if (img.shape[1], img.shape[0]) != (640, 480):
                img = cv2.resize(img, (640, 480), interpolation=cv2.INTER_AREA)
            cv2.imwrite(os.path.join(D, 'enh_' + f), img, [cv2.IMWRITE_JPEG_QUALITY, 95])
            ok += 1
        except Exception as e:
            log('frame fail %s/%s: %s' % (os.path.basename(D), f, e))
    log('done %s ok=%d/%d %.0fs' % (os.path.basename(D), ok, len(files), time.time() - t0))

if __name__ == '__main__':
    main()
