#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""Headless RuTube live-channel hunter for GitHub Actions (Phoenix 89S lab)."""
import os, re, sys, time, json
from urllib.parse import urlencode
import requests

BASE = 'https://rutube.ru'
SEARCH_URL = BASE + '/api/search/video/'
FEED_URL = (BASE + '/api/feeds/autowidget/2?client=wdp'
            '&show_hidden_videos=True&show_user_hidden_videos=True&origin__type=rst,rspa')
OUT = os.getenv('RUTUBE_OUTPUT', 'RUTUBE_LIVE.m3u')
QUERIES = [q.strip() for q in os.getenv(
    'RUTUBE_QUERIES',
    'прямой эфир телеканал; Первый канал прямой эфир; Россия 1 прямой эфир;'
    ' НТВ прямой эфир; РЕН ТВ прямой эфир; ТВЦ прямой эфир;'
    ' телеканал live; прямой эфир новости').split(';') if q.strip()]
PAGES = max(1, min(int(os.getenv('RUTUBE_SEARCH_PAGES', '3')), 5))
LIMIT = max(1, min(int(os.getenv('RUTUBE_SEARCH_LIMIT', '30')), 50))
HEADERS = {'User-Agent':'Mozilla/5.0 (X11; Linux x86_64) AppleWebKit/537.36 Chrome/125 Safari/537.36',
           'Accept':'application/json, */*', 'Referer':'https://rutube.ru/'}

session = requests.Session(); session.headers.update(HEADERS)

def norm(s):
    return ' '.join(re.sub(r'[^0-9a-zа-я]+',' ',str(s or '').lower().replace('ё','е')).split())

def clean_title(s):
    return re.sub(r'^прямой эфир[\s:;,-–—]*','',str(s or '').strip(),flags=re.I).strip() or str(s or '').strip()

def payload_items(data):
    if not isinstance(data,dict): return []
    if isinstance(data.get('results'),list): return data['results']
    for k in ('data','feed','items'):
        v=data.get(k)
        if isinstance(v,dict):
            z=payload_items(v)
            if z:return z
        if isinstance(v,list):return v
    return []

def unpack(entry):
    if not isinstance(entry,dict):return {},''
    obj=entry.get('object') if isinstance(entry.get('object'),dict) else entry
    ct=entry.get('content_type')
    model=ct.get('model','').lower() if isinstance(ct,dict) else ''
    return obj,model

def parse_search(data, query, group):
    hits=[]; qtokens=set(norm(query).split())
    for e in payload_items(data):
        obj,model=unpack(e)
        if model in {'person','userchannel','channel','tv'}:continue
        vid=obj.get('id') or obj.get('video_id') or e.get('id')
        title=str(obj.get('title') or obj.get('name') or e.get('title') or '').strip()
        if not vid or not title or obj.get('is_paid') or e.get('is_paid'):continue
        origin=str(obj.get('origin_type') or e.get('origin_type') or '').lower().strip()
        dur=obj.get('duration',e.get('duration'))
        try: dur=float(dur) if dur not in (None,'') else None
        except (TypeError,ValueError):dur=None
        if origin not in {'rst','rspa','live','live_stream','livestream'} and dur != 0:continue
        nt=norm(title); score=1.0 if norm(query) in nt else (len(qtokens & set(nt.split()))/max(1,len(qtokens)))
        threshold=.70 if len(qtokens)<=1 else .60
        if score<threshold:continue
        cat=obj.get('category') or e.get('category') or group
        if isinstance(cat,dict):cat=cat.get('name') or cat.get('title') or group
        hits.append({'id':str(vid),'title':clean_title(title),'group':str(cat or group).strip(), 'score':score})
    return hits

def extract_feed(data):
    found=[]
    def add(raw, group='Прямые эфиры'):
        if not isinstance(raw,dict):return
        vid=raw.get('id'); title=raw.get('title')
        if not vid or not title or raw.get('duration') not in (None,0) or raw.get('origin_type')=='ifrm' or raw.get('is_paid'):return
        cat=raw.get('category') or group
        if isinstance(cat,dict):cat=cat.get('name') or group
        found.append({'id':str(vid),'title':clean_title(title),'group':str(cat or group)})
    if not isinstance(data,dict):return found
    for item in data.get('results',[]) or []:
        if isinstance(item,dict) and item.get('childs'):
            for child in item['childs']:add(child,item.get('name') or 'Прямые эфиры')
        else:add(item)
    feed=data.get('feed')
    if isinstance(feed,dict):
        res=feed.get('resources') or []
        if len(res)>1 and isinstance(res[1],dict):
            for item in res[1].get('items') or []:add(item)
    return found

def get_play_options(vid):
    r=session.get(f'{BASE}/api/play/options/{vid}',timeout=20)
    try:return r.json()
    except Exception:return {}

def extract_hls(data):
    if not isinstance(data,dict):return None
    v=data.get('video') if isinstance(data.get('video'),dict) else {}
    live=data.get('live_streams') or v.get('live_streams')
    if isinstance(live,dict):
        hls=live.get('hls')
        if isinstance(hls,list) and hls and isinstance(hls[0],dict):return hls[0].get('url')
    return None

def resolve_playlist_url(url):
    if not url:return None
    try:
        r=session.get(url,timeout=20)
        if r.status_code!=200:return None
        body=r.text
        # If master m3u8, select the first variant URL (the feed is refreshed each run).
        lines=[x.strip() for x in body.splitlines() if x.strip()]
        for i,line in enumerate(lines):
            if line.startswith('#EXT-X-STREAM-INF') and i+1<len(lines):
                nxt=lines[i+1]
                return requests.compat.urljoin(url,nxt)
        return url if '#EXTM3U' in body else None
    except requests.RequestException:return None

def main():
    print('Phoenix 89S lab | RuTube automatic live hunter')
    candidates=[]; seen=set()
    try:
        r=session.get(FEED_URL,timeout=25); r.raise_for_status()
        feed_hits=extract_feed(r.json())
        print(f'Feed: {len(feed_hits)} candidate(s)')
        for h in feed_hits:
            if h['id'] not in seen:seen.add(h['id']);candidates.append(h)
    except Exception as exc:print(f'Feed query warning: {exc}')
    for q in QUERIES:
        print(f'Search query: {q}')
        for page in range(1,PAGES+1):
            try:
                params=urlencode({'query':q,'page':page,'limit':LIMIT})
                r=session.get(SEARCH_URL+'?'+params,timeout=25);r.raise_for_status(); data=r.json()
                hits=parse_search(data,q,'Поиск RuTube')
                for h in hits:
                    if h['id'] not in seen:seen.add(h['id']);candidates.append(h)
                if not payload_items(data):break
                time.sleep(.25)
            except Exception as exc:
                print(f'  query/page warning: {exc}');break
    print(f'Unique live candidates: {len(candidates)}')
    rows=[]
    for idx,item in enumerate(candidates,1):
        try:
            opts=get_play_options(item['id'])
            # deny blocked or paid/iframe-only entries
            if opts.get('type') in ('blocking_rule','player_stub') or opts.get('iframe_url'):continue
            hls=extract_hls(opts)
            direct=resolve_playlist_url(hls)
            if not direct:continue
            rows.append((item['group'],item['title'],item['id'],direct))
            print(f'[{idx}/{len(candidates)}] OK: {item["title"]}')
        except Exception as exc:print(f'[{idx}/{len(candidates)}] skip {item["title"]}: {exc}')
        time.sleep(.15)
    # Stable unique output by stream URL.
    unique=[]; urls=set()
    for row in rows:
        if row[3] not in urls:urls.add(row[3]);unique.append(row)
    with open(OUT,'w',encoding='utf-8',newline='\n') as f:
        f.write('#EXTM3U\n')
        for group,title,vid,url in unique:
            safe_title=title.replace('"','').replace('\n',' ').strip()
            safe_group=group.replace('"','').replace('\n',' ').strip()
            f.write(f'#EXTINF:-1 tvg-id="rutube-{vid}" group-title="{safe_group}",{safe_title}\n{url}\n')
    print(f'Playlist written: {OUT}; playable streams: {len(unique)}')
    if not unique:
        print('No playable live streams resolved.');return 2
    return 0

if __name__=='__main__':sys.exit(main())
