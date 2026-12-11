#!/usr/bin/env python3
# 腾讯云 CI 图像超分（2x）客户端：供 cam_analyze 在分析前调用
import hashlib, hmac, os, time, urllib.parse, urllib.request

ENV_FILE = '/root/.cloud-keys.env'
_cache = {}

def _env():
    if _cache:
        return _cache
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
    _cache.update(vals)
    return _cache

def _sign(sid, skey, method, path, headers):
    start = int(time.time()) - 60; end = start + 3600
    key_time = '%d;%d' % (start, end)
    sign_key = hmac.new(skey.encode(), key_time.encode(), hashlib.sha1).hexdigest()
    hdrs = sorted((k.lower(), v) for k, v in headers.items())
    ch = '&'.join('%s=%s' % (k, urllib.parse.quote(v, safe='')) for k, v in hdrs)
    http_string = '%s\n%s\n\n%s\n' % (method.lower(), path, ch)
    sts = 'sha1\n%s\n%s\n' % (key_time, hashlib.sha1(http_string.encode()).hexdigest())
    sig = hmac.new(sign_key.encode(), sts.encode(), hashlib.sha1).hexdigest()
    return ('q-sign-algorithm=sha1&q-ak=%s&q-sign-time=%s&q-key-time=%s'
            '&q-header-list=%s&q-url-param-list=&q-signature=%s') % (
        sid, key_time, key_time, ';'.join(k for k, _ in hdrs), sig)

def enhance_file(src, dst, tag='cam-sr-ai'):
    """腾讯超分 2x 后保存到 dst；失败抛异常"""
    env = _env()
    sid = env.get('TENCENT_SECRET_ID'); skey = env.get('TENCENT_SECRET_KEY')
    bucket = env.get('TENCENT_BUCKET'); region = env.get('TENCENT_REGION', 'ap-guangzhou')
    if not all((sid, skey, bucket)):
        raise RuntimeError('no tencent keys')
    import json
    host = '%s.cos.%s.myqcloud.com' % (bucket, region)
    name = os.path.basename(src)
    src_key = '%s/%s/%s' % (tag, time.strftime('%Y%m%d%H%M%S'), name)
    out_rel = '%s_out.jpg' % name[:-4]
    pic_ops = json.dumps({'is_pic_info': 1, 'rules': [{'fileid': out_rel, 'rule': 'ci-process=AISuperResolution'}]})
    data = open(src, 'rb').read()
    h = {'host': host, 'pic-operations': pic_ops, 'content-type': 'image/jpeg'}
    req = urllib.request.Request('https://%s/%s' % (host, src_key), data=data, method='PUT',
                                 headers={'Authorization': _sign(sid, skey, 'put', '/' + src_key, h),
                                          'Pic-Operations': pic_ops, 'Content-Type': 'image/jpeg'})
    with urllib.request.urlopen(req, timeout=120) as r:
        r.read()
    out_key = '%s/%s' % (src_key.rsplit('/', 1)[0], out_rel)
    h2 = {'host': host}
    req2 = urllib.request.Request('https://%s/%s' % (host, out_key),
                                  headers={'Authorization': _sign(sid, skey, 'get', '/' + out_key, h2)})
    with urllib.request.urlopen(req2, timeout=120) as r:
        open(dst, 'wb').write(r.read())
    return dst

def enhance_paths(paths, outdir):
    """批量超分；任一失败则抛异常（调用方回退本地增强）"""
    os.makedirs(outdir, exist_ok=True)
    outs = []
    for p in paths:
        dst = os.path.join(outdir, os.path.basename(p))
        enhance_file(p, dst)
        outs.append(dst)
    return outs
