#!/usr/bin/env python3
# 腾讯云 CI 图像超分(2x) + 本地提亮：<批次目录>/enh_snap_*.jpg
# 用法: python3 tencent_enhance.py <批次目录>
# 依赖: 腾讯云 COS 桶（cs-1557717326 / ap-guangzhou），密钥在 /root/.cloud-keys.env
import hashlib, hmac, json, os, sys, time, urllib.parse, urllib.request

ENV_FILE = '/root/.cloud-keys.env'
LOG = '/tmp/tencent_enh_auto.log'

def log(msg):
    try:
        with open(LOG, 'a') as f:
            f.write('%s %s\n' % (time.strftime('%Y-%m-%d %H:%M:%S'), msg))
    except Exception:
        pass

def load_env():
    vals = {}
    if os.path.exists(ENV_FILE):
        for line in open(ENV_FILE, encoding='utf-8', errors='ignore'):
            line = line.strip()
            if '=' in line and not line.startswith('#'):
                k, v = line.split('=', 1)
                vals[k.strip()] = v.strip().strip('"\'')
    for k in ('TENCENT_SECRET_ID', 'TENCENT_SECRET_KEY', 'TENCENT_BUCKET', 'TENCENT_REGION'):
        if os.environ.get(k):
            vals[k] = os.environ[k]
    return vals

def sign(sid, skey, method, path, headers, params=None):
    start = int(time.time()) - 60; end = start + 3600
    key_time = '%d;%d' % (start, end)
    sign_key = hmac.new(skey.encode(), key_time.encode(), hashlib.sha1).hexdigest()
    params = params or {}
    enc = {k: urllib.parse.quote(v, safe='') for k, v in params.items()}
    items = sorted(enc.items())
    cp = '&'.join('%s=%s' % (k, v) for k, v in items)
    hdrs = sorted((k.lower(), v) for k, v in headers.items())
    ch = '&'.join('%s=%s' % (k, urllib.parse.quote(v, safe='')) for k, v in hdrs)
    http_string = '%s\n%s\n%s\n%s\n' % (method.lower(), path, cp, ch)
    sts = 'sha1\n%s\n%s\n' % (key_time, hashlib.sha1(http_string.encode()).hexdigest())
    sig = hmac.new(sign_key.encode(), sts.encode(), hashlib.sha1).hexdigest()
    return ('q-sign-algorithm=sha1&q-ak=%s&q-sign-time=%s&q-key-time=%s'
            '&q-header-list=%s&q-url-param-list=%s&q-signature=%s') % (
        sid, key_time, key_time, ';'.join(k for k, _ in hdrs), ';'.join(k for k, _ in items), sig)

def main():
    if len(sys.argv) < 2 or not os.path.isdir(sys.argv[1]):
        log('skip: bad dir')
        return
    D = sys.argv[1]
    env = load_env()
    sid = env.get('TENCENT_SECRET_ID'); skey = env.get('TENCENT_SECRET_KEY')
    bucket = env.get('TENCENT_BUCKET'); region = env.get('TENCENT_REGION', 'ap-guangzhou')
    if not all((sid, skey, bucket)):
        log('skip %s: no tencent keys' % os.path.basename(D))
        return
    import cv2
    import numpy as np

    host = '%s.cos.%s.myqcloud.com' % (bucket, region)
    files = sorted(f for f in os.listdir(D) if f.startswith('snap_') and f.endswith('.jpg'))
    if not files:
        log('skip %s: no frames' % os.path.basename(D))
        return
    bname = os.path.basename(D)
    t0 = time.time(); ok = 0

    def cos_put(key, data, pic_ops):
        h = {'host': host, 'pic-operations': pic_ops, 'content-type': 'image/jpeg'}
        req = urllib.request.Request('https://%s/%s' % (host, key), data=data, method='PUT',
                                     headers={'Authorization': sign(sid, skey, 'put', '/' + key, h),
                                              'Pic-Operations': pic_ops, 'Content-Type': 'image/jpeg'})
        with urllib.request.urlopen(req, timeout=120) as r:
            return r.read().decode('utf-8', 'ignore')

    def cos_get(key):
        h = {'host': host}
        req = urllib.request.Request('https://%s/%s' % (host, key),
                                     headers={'Authorization': sign(sid, skey, 'get', '/' + key, h)})
        with urllib.request.urlopen(req, timeout=120) as r:
            return r.read()

    for f in files:
        try:
            raw = open(os.path.join(D, f), 'rb').read()
            src_key = 'cam-sr/%s/%s' % (bname, f)
            out_rel = '%s/%s_out.jpg' % (bname, f[:-4])
            pic_ops = json.dumps({'is_pic_info': 1, 'rules': [{'fileid': out_rel, 'rule': 'ci-process=AISuperResolution'}]})
            cos_put(src_key, raw, pic_ops)
            # CI 会在 fileid 前加源目录前缀
            out_key = 'cam-sr/%s/%s' % (bname, out_rel)
            data = cos_get(out_key)
            img = cv2.imdecode(np.frombuffer(data, np.uint8), cv2.IMREAD_COLOR)
            if img is None:
                raise RuntimeError('decode fail')
            # 本地提亮（腾讯超分不改曝光）
            g = cv2.cvtColor(img, cv2.COLOR_BGR2GRAY)
            med = max(1.0, float(np.median(g)))
            gamma = float(np.clip(np.log(90.0 / 255.0) / np.log(med / 255.0), 0.5, 2.0))
            lut = np.array([((v / 255.0) ** gamma) * 255 for v in range(256)]).astype('uint8')
            out = cv2.LUT(img, lut)
            lab = cv2.cvtColor(out, cv2.COLOR_BGR2LAB)
            l, a, b = cv2.split(lab)
            l = cv2.createCLAHE(clipLimit=2.0, tileGridSize=(8, 8)).apply(l)
            out = cv2.cvtColor(cv2.merge([l, a, b]), cv2.COLOR_LAB2BGR)
            bl = cv2.GaussianBlur(out, (0, 0), 1.0)
            out = cv2.addWeighted(out, 1.15, bl, -0.15, 0)
            cv2.imwrite(os.path.join(D, 'enh_' + f), out, [cv2.IMWRITE_JPEG_QUALITY, 95])
            ok += 1
        except Exception as e:
            log('frame fail %s/%s: %s' % (bname, f, e))
    log('done %s ok=%d/%d %.0fs' % (bname, ok, len(files), time.time() - t0))

if __name__ == '__main__':
    main()
