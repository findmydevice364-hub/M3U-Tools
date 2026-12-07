#!/usr/bin/env python3
# -*- coding: utf-8 -*-

"""
M3U DOMAIN DISCOVERY WORKER
NLConnect reference domain database
Version 2.1-expanded-fixed

Исправления:
- Реализован SAVE_INTERVAL
- Проверка HTTP-статуса
- Проверка final_url после редиректа
- Разделение classification / validation_status
- Шаблоны и неполные URL сохраняются в диагностику
- Периодическое сохранение Master-результатов
- Более точный учёт ошибок и пропущенных доменов
"""

import asyncio
import aiohttp
import csv
import json
import logging
import re
import hashlib
import socket
import ipaddress
import sys
from pathlib import Path
from urllib.parse import urljoin, urlparse, urldefrag
from datetime import datetime, timezone
from collections import defaultdict, Counter
from html.parser import HTMLParser
from dataclasses import dataclass, field
from typing import Optional, List, Dict, Any, Set, Tuple


VERSION = "2.1-expanded-fixed"
BUILD_DATE = "2026-12-07"

SOURCE = (
    "https://www.nlconnect.org/over-ons/"
    "nlconnect-reference-list-of-sanctioned-media-domains"
)

OUTPUT = Path("results")
OUTPUT.mkdir(exist_ok=True)

# ============================================================
# PARAMETERS
# ============================================================

DOMAIN_CONCURRENCY = 45
MASTER_CONCURRENCY = 30
PAGE_CONCURRENCY = 20          # слегка увеличен

TIMEOUT = 15
CONNECT_TIMEOUT = 8
MAX_PAGE_SIZE = 2 * 1024 * 1024
MAX_PAGES_PER_DOMAIN = 20
MAX_TOTAL_PAGES = 50000
MAX_REDIRECTS = 5

SAVE_INTERVAL = 25             # сохранять каждые N доменов

USER_AGENT = "M3U-Worker-Public-Discovery/2.1-expanded-fixed"
ACCEPT_HEADER = "text/html,application/json,application/javascript,*/*"
ACCEPT_LANGUAGE = "ru-RU,ru;q=0.9,en-US;q=0.8,en;q=0.7"

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)-7s] %(message)s",
    datefmt="%Y-%m-%d %H:%M:%S",
)
log = logging.getLogger("M3U-WORKER")


# ============================================================
# COMPLETE EMBEDDED DOMAIN DATABASE (без изменений)
# ============================================================

DOMAINS_TEXT = r"""
sputniknews.com
1tv.live
1tv.ru
bgtrk.ru
journal-neo.org
journal-neo.su
katehon.com
ntv.ru
orientalreview.org
ren.tv
rt.com
rtarabic.com
rtde.world
rtde.xyz
smotrim.ru
snanews.de
sputnikarabic.ae
swentr.site
tsargrad.tv
tvc.ru
tvzvezda.ru
vgtrk.ru
*.ria.ru
*.rtde.live
*.rtde.me
*.rtde.site
*.rtde.tech
*.rtde.website
1prime.ru
1tv.com
1tvrus.com
actualidad-rt.com
adygtv.ru
alaniatv.ru
armeniasputnik.am
armystandard.ru
baltnews.com
belgorodtv.ru
biratv.ru
br-tvr.ru
cheltv.ru
chgtrk.ru
dontr.ru
eadaily.com
elaltay.ru
esrt.online
esrt.press
fondsk.ru
freeintertv.com
gtrf.ru
gtrk-kaluga.ru
gtrk-kostroma.ru
gtrk-saratov.ru
gtrk-volga.ru
gtrk-vyatka.ru
gtrk.ru
gtrk.tv
gtrkamur.ru
gtrkchita.ru
gtrkdagestan.ru
gtrkkchr.ru
gtrkkursk.ru
gtrkmariel.ru
gtrkoka.ru
gtrkpskov.ru
gtrksakha.ru
gtrksmolensk.ru
gtrktuva.ru
gtrkvainah.tv
ingushetiatv.ru
inosmi.ru
ivteleradio.ru
iz.ru
jinrieluosi.cn
kamchatka.tv
kubantv.ru
lenta.ru
live-tv-channels.org
livehdtv.net
lotosgtrk.ru
mordoviatv.ru
murman.tv
noticiabrasil.net.br
nsktv.ru
ontvtime.tv
orientalreview.su
pomorie.ru
pressria.ru
radiozvezda.ru
region-tyumen.ru
rossiyasegodnya.com
rt-russian.livejournal.com
rt.rs
rtde.life
rtde.live
rtde.me
rtde.team
rtde.tech
rtde.website
rtenfrance.tv
rubaltic.ru
russia58.tv
russiatoday.ru
southfront.press
spnfa.ir
sputnik-abkhazia.info
sputnik-georgia.com
sputnik-ossetia.com
sputnik-tj.com
sputnik.az
sputnik.by
sputnik.kg
sputnik.kz
sputnikglobe.com
sputniknews.cn
sputniknews.in
sputniknews.jp
sputniknewslv.com
sputnikportal.rs
stavropolye.tv
strategic-culture.su
tok.media
trt-tv.ru
tv-karelia.ru
tvci.ru
tvsamara.ru
tvtomsk.ru
udmtv.ru
ugoria.tv
ukraina.ru
vesti-kaliningrad.ru
vesti-kalmykia.ru
vesti-krasnoyarsk.ru
vesti-lipetsk.ru
vesti-omsk.ru
vesti-perm.ru
vesti-sochi.tv
vesti-ural.ru
vesti-yamal.ru
vesti-yaroslavl.ru
vesti.ru
vesti22.tv
vesti42.ru
vesti53.com
vestidv.ru
vestiirk.ru
vestikbr.ru
vestinn.ru
vestiorel.ru
vestiprim.ru
vestirama.ru
vestitambov.ru
vestitula.ru
vestivrn.ru
vgtrk.com
vladtv.ru
volgograd-trv.ru
wwitv.com
zvezdaweekly.ru
*.iz.ru
*.news-front.su
*.rt.com
*.rtde.life
*.rtde.team
*.rubaltic.ru
*.sputniknews.com
*.sputnikportal.rs
*.tsargrad.tv
*.tvzvezda.ru
*.voiceofeurope.com
a-russia.ru
allmake.net
federalnoe.tv
ficus.tv
freedert.online
galam-tv.com
gipnomag.ru
glaz-tv.net
glaz.tv
icanlive.tv
kino24.online
livetvcentral.com
mediabay.tv
mobileapiru.com
naoblake.com
news-front.su
noticiaslatam.lat
on24tv.ru
online-red.online
ontvtime.online
ottv.xyz
redstar.ru
rg.ru
ria.ru
rtde.domains
rtde.info
rtde.online
rtde.press
rtde.site
rtde.top
rtr-planeta.com
ru1.su
rus24tv.net
russia.tv
rutv.pw
rutv.work
serial2go.com
serialrus.tv
sezon.tv
smotreshka.tv
smotret-tv.live
spb.ru
sputnik.tj
sputnik24.tv
sputniknews-uz.com
sputniknews.africa
sputniknews.gr
sputniknews.kz
sputniknews.lt
sputniknews.ru
sweet-tv.net
tas-ix.tv
telegoo.cc
teleon.tv
televizorus.online
tv-100.com
tv-only.online
tv124.top
tv159.top
tv2free.ru
tv38.top
tv96.top
tvrf.city
uztv.top
viaway.com
voiceofeurope.com
vsevtv.com
*.1tv.ru
*.actualidad-rt.com
*.dert.online
*.dert.site
*.dert.tech
*.eadaily.com
*.esrt.online
*.esrt.press
*.fondsk.ru
*.freeassange.tech
*.freede.tech
*.freedert.online
*.journal-neo.org
*.journal-neo.su
*.katehon.com
*.lenta.ru
*.news-front.info
*.ntv.ru
*.orientalreview.org
*.orientalreview.su
*.ren.tv
*.rg.ru
*.rg.su
*.rt.programmier-opa.de
*.rt.rs
*.rtde.agency
*.rtde.expert
*.rtde.info
*.rtde.media
*.rtde.online
*.rtde.org
*.rtde.press
*.rtde.world
*.rtde.xyz
*.Rtdefree.info
*.Rtdefree.online
*.Rtdefree.tech
*.Rtnewsde.com
*.Rtnewsde.online
*.Rtnewsde.pro
*.Rtnewsde.site
*.Rtnewsde.tech
*.rtr-planeta.com
*.rtr-planeta.ru
*.snanews.de
*.southfront.press
*.sputnik-abkhazia.info
*.sputnik-georgia.com
*.sputnik.az
*.sputnik.by
*.sputnik.kg
*.sputnik.kz
*.sputnik.tj
*.sputnikglobe.com
*.sputniknews.africa
*.sputniknews.cn
*.sputniknews.kz
*.sputniknews.ru
*.strategic-culture.org
*.swentr.site
*.tvc.ru
*.vesti.ru
10.troya.tv
11.troya.tv
1rus.ru
2.troya.tv
203040.ru
24h.tv
2tv.biz
2tv.monster
2tv.one
3.troya.tg
5-tv.ru
5.troya.tv
6.troya.tv
78.ru
8.troya.tv
9.troya.tv
akado.ru
alltv.su
am01.spr24.net
anekdottv.tv
ani.tlum.ru
anodialog.ru
antifriz.tv
aparat.com
apptv.space
arena.gipnomag.ru
arm-tv.com
artv.watch
awtv.ru
azrotv.com
b2c.passport.rt.ru
bcumedia.pro
beeline.tv
belarus24.by
bestalfa-iptv.com
bestrussia.tv
bg.rbth.com
blinktv.cc
bobor.pm
boxfon.ru
br.rbth.com
cardshara.me
cbilling.eu
cdn.am01.spr24.net
cdn.ch01.spr24.net
cdn.eu01.spr24.net
cdn.fr01.spr24.net
cdn.nl01.spr24.net
cdn.ottg.tv
cdn.pl01.spr24.net
cdn.ru01.spr24.net
cdn.ru02.spr24.net
ch01.spr24.net
chas.tv
chetv.ru
cinetv.ru
crdtv.net
ctc.ru
ctckids.ru
ctclove.ru
ctcmedia.ru
cultradio.ru
de.rbth.com
de.troya.tv
debilizator.tv
debtv.eu
dert.online
dert.site
dert.tech
digitalrussia.tv
doc-tv.ru
dom.ru
domashniy.ru
dozatv.org
dp.ru
dzen.ru
edem-tv.ru
edemtv.me
edemtv.my1.ru
edemtv.smarttv-iptv.ru
efir-Tv.online
empire-auto.ru
en.shop-rt.com
es.rbth.com
eu01.spr24.net
fantv.ru
fapnews.ru
federal-tv.online
federal.tv
fenixplus.tv
fr.rbth.com
fr01.spr24.net
fra.mobileapiru.com
freeassange.tech
freede.tech
genip.tv
gentv.cc
glaz-ok.online
glaz-tv.top
glaztv.online
global-media.info
guljaj.com
hd.kinopoisk.ru
hindi.sputniknews.in
hk.troya.tv
home-ottv.com
hr.rbth.com
i-edem.tv
i-look.tv
ictv.cc
id.rbth.com
iedem.tv
ilook.tv
ilooktv.com
inforos.ru
inner-live.com
interntv.ru
ip-tv.best
ip.ontivi.net
ip.tivix.co
ip.viks.tv
iptv-content.rv77.pw
iptv-home.net
iptv-online.cc
iptv-online.me
iptv-revolution.com
iptv-secured.com
iptv.gb.net
iptv.online
iptv2022.com
iptvlist.ru
iptvonline.ddns.net
iseetv.net
iseetv.ru
istoriya.tv
it.rbth.com
itv.live
itvlime.com
izvestia.ru
jinopro.net
jitv.ru
jp.rbth.com
kartina.tv
kartinausa.tv
kineskop.club
kino.tricolor.tv
kinorai.org
kion.ru
klimedia.space
komanda2.ru
komedia-tv.ru
kooapp.com
kprf.ru
ldpr.ru
lime-tv.ru
limehd.tv
limehed.ru
litehd.tv
live.domatv.net
liveonlineradio.net
loobloo.tv
m.5-tv.ru
m.sport-express.ru
m.stargrad.tv
m.tvzezda.ru
magtv.top
mama-tv.ru
mama.tlum.ru
maximustv.de
media.a-russia.ru
mediapatriot.ru
megatv.online
melord.net
melord.ru
mgts.ru
mir-tv.club
mir-tv.de
mirtesen.tsargdrad.tv
mk.rbth.com
mojapp.in
more.tv
mosfilmgold.ru
movix.ru
moya-planeta.ru
mt.media
mtsru.ru
mult.tlum.ru
myantifriz.com
myru.top
nasharu.tv
nation-news.ru
naukatv.ru
network.1tv.com
new-rus.tv
new.limehd.tv
newpeople.ru
newru.tv
news-front.info
news.front.su
nl.troya.tv
nl01.spr24.net
nsk-tv.narod.ru
ntvplus.ru
ntvplus.tv
odusb.ru
odysee.com
ok.ru
okko.tv
old.murman.tv
on-tv.ru
oneliketv.net
online-red.com
online-red.me
online-red.pro
online-red.tv
online-television.net
online-tv.live
online.glaz.tv
onlinetv.one
onlinetv.su
only-tv.org
ontvtime.me
ontvtime.pro
ontvtime.ru
oruzhie.tv
ott-antifriz.com
ott-iptv-connect.com
ott.domatv.net
ottbill.cc
ottclub.tv
ottplayer.tv
ovego.tv
oxe.by
oz.sputniknews-uz.com
pc.limehd.tv
peontv.com
pervy-advokat.ru
pervyi-tv.online
pl01.spr24.net
player.smotrim.ru
playtv.fr
pockettvplus.com
pokaz.me
portal.ott.pink
premier.one
pressmia.ru
privet-tv.com
pro-tv.net
prosto-tv.net
radio-tv.online
radiomayak.ru
radiorus.ru
radiounost.ru
radiovesti.ru
rbth.asia
rbth.com
rbth.ru
readovka.news
ren-tv.com
rfn.ru
riafan.ru
rian.com.ua
rian.ru
riarealty.ru
ritsatv.ru
rossia1.online
rossiya1.com
rostishkatv.one
royale-iptv.com
rrn.world
rs.rbth.com
rsport.ru
rt.programmier-opa.de
rtde.agency
rtde.expert
rtde.media
rtde.org
rtde.ru
rtdefree.info
rtdefree.online
rtdefree.tech
rtnewsde.com
rtnewsde.online
rtnewsde.pro
rtnewsde.site
rtnewsde.tech
rtr-planeta.ru
rtr.spb.ru
rtrplanetausa.bubbleapps.io
ru-iptv.net
ru-tv.click
ru-tv.net
ru.arctic.ru
ru.rtbh.com
ru.spbtv.com
ru.troya.tv
ru01.spr24.net
ru02.spr24.net
ru2.troya.tv
rudetective.tv
rueconomics.ru
rulook.tv
rulooktv.com
ruptly.tv
rus-iptv.online
rus-tv.eu
rus24.online
rus24.tv
rusroman.ru
russia-tv.online
russiractuelle.fr
russisches-tv-fernsehen.de
russkie.org
russkoe-tv.com
russkoetv.shop
russkoetv.top
rustore.ru
rustv.life
rustv.xyz
rutube.news
rutube.ru
rutubeinfo.ru
rutuner.ru
rutv.monster
ruvr.ru
ruxet.com
rytube.by
samorodok.tv
sarafan-tv.ru
sectsco.org
see-me.ru
seelisten.eu
seelisten.ru
sh365.org
shara-tv.org
shara.online
shara.tv
sharavoz.com
sharavoz.ru
sharavoz.tk
sharavoz.tv
sharavoz.xyz
sharechat.com
shop-rt.com
showmustpodcast.life
si.rbth.com
smotret.tv
smotri-vip.net
smotrite.only-tv.org
smotriti.ru
snegiri.tv
social.5-tv.ru
social.rueconomics.ru
spastv.ru
spbtv.online
spbtvonline.ru
sport-express.ru
spravedlivo.ru
sputnik-georgia.ru
sputnikmediabank.com
sputniknews.lat
sputniknews.vn
sputniknewsbr.com.br
static.riafan.ru
storage.ruptly.tv
str01.ottg.tv
str02.ottg.tv
str03.ottg.tv
str04.ottg.tv
str05.ottg.tv
str06.ottg.tv
str07.ottg.tv
str08.ottg.tv
str09.ottg.tv
str10.ottg.tv
str11.ottg.tv
str12.ottg.tv
str13.ottg.tv
str14.ottg.tv
str15.ottg.tv
str16.ottg.tv
str17.ottg.tv
str18.ottg.tv
str19.ottg.tv
str20.ottg.tv
str21.ottg.tv
str22.ottg.tv
str23.ottg.tv
str24.ottg.tv
str25.ottg.tv
str26.ottg.tv
str99.ottg.tv
strashnoe.tv
strategic-culture.org
streaming-elbrus.su
streema.com
sunduk.tv
supersmartv.com
techno24.tv
tele-planeta.com
telecola.tv
telecolatv.net
teleguide.info
telek.one
telekarta-tv-online.ru
telekarta-tv.online
telekarta.tv
telepromtv.co.il
televizor.media
televizor24tochka.ru
televizormedia.online
televizorus.com
telik.live
telik.top
tlum.ru
topiptv.in
topiptv.info
topiptv.link
toptelebox.de
tricolor.city
tricolor.tv
tv-lider.net
tv-nasha.ru
tv-portal.ru
tv-pult.com
tv-rf.com
tv-russia.live
tv-zvezda.ru
tv.mail.ru
tv.online24.ru
tv.ru.net
tv.team
tv54.top
tvapp.fun
tvapp.live
tvefir.online
tverkran.net
tvigle.ru
tvin.su
tviptv.ru
tvizor.org
tvkultura.ru
tvlider.net
tvoe.live
tvonline.live
tvplusonline.ru
tvr.by
tvrf.online
tvru.su
tvset.cc
tvshara.net
tvsvoi.online
tvtvtv.ru
tvzavr.ru
u-mama.ru
ua.troya.tv
udtcqvfe.rostelekom.xyz
ural.web
uzbektv.net
velestore.su
vestifinance.ru
vimax.tv
vip-drive.net
vip.tvua.biz
vipdrive.net
viplime.fun
visualrian.ru
vitrina.tv
vizardtv.com
vk.cc
vk.com
vk.me
vk.ru
vkontakte.ru
vkvideo.ru
voiceofrussia.com
vsetv.xyz
vsewtv.top
wap.azrotv.com
webcamonline.ru
weibo.com
whoiswho.dp.ru
wink.ru
xittv.net
xn----8sbafpsdo3dff2b1j.xn--p1ai
xn--35-dlcmp7ch.xn--p1ai
xn--90a3agdb.xn--p1ai
xn--c1acbl2abdlkab1og.xn--p1ai
y666.tv
yaom.ru
z-tv.top
zedom.net
zeos.online
zvezdalive.ru
zvezdamedia.ru
zvezdanews.ru
zvezdatv.ru
"""


# ============================================================
# DATABASE
# ============================================================

def load_database() -> Tuple[List[str], List[str]]:
    entries: Set[str] = set()
    wildcards: Set[str] = set()

    for raw in DOMAINS_TEXT.splitlines():
        value = raw.strip().lower().rstrip(".")
        if not value:
            continue
        if value.startswith("*."):
            wildcards.add(value[2:])
        else:
            entries.add(value)

    roots = entries | wildcards
    return sorted(roots), sorted(wildcards)


DOMAINS, WILDCARDS = load_database()


# ============================================================
# UTILS
# ============================================================

def timestamp() -> str:
    return datetime.now(timezone.utc).isoformat()


def stream_type(url: str) -> Optional[str]:
    try:
        path = urlparse(url).path.lower()
    except Exception:
        return None
    if path.endswith(".m3u8"):
        return "HLS"
    if path.endswith(".mpd"):
        return "DASH"
    if path.endswith(".m3u"):
        return "M3U"
    return None


def normalize_url(url: str) -> str:
    try:
        return urldefrag(url.strip())[0].rstrip(".,;\"')]}>")
    except Exception:
        return url.strip()


def is_allowed_host(host: Optional[str]) -> bool:
    if not host:
        return False
    host = host.lower().rstrip(".")
    if host in DOMAINS:
        return True
    for wildcard in WILDCARDS:
        if host == wildcard or host.endswith("." + wildcard):
            return True
    return False


async def safe_public_host(host: str) -> bool:
    try:
        loop = asyncio.get_running_loop()
        addresses = await loop.getaddrinfo(host, None, type=socket.SOCK_STREAM)
        if not addresses:
            return False
        for address in addresses:
            ip = ipaddress.ip_address(address[4][0])
            if not ip.is_global:
                return False
        return True
    except Exception:
        return False


# ============================================================
# HLS CLASSIFICATION + URL VALIDATION
# ============================================================

def classify_hls_playlist(body: str) -> Dict[str, Any]:
    """Возвращает classification + validation_status."""
    if not body:
        return {
            "classification": "UNKNOWN",
            "validation_status": "EMPTY",
            "variants_count": 0,
            "segments_count": 0,
            "valid": False,
            "error": "Empty response",
        }

    lines = [line.strip() for line in body.splitlines() if line.strip()]

    if not lines or lines[0] != "#EXTM3U":
        return {
            "classification": "UNKNOWN",
            "validation_status": "NO_EXTM3U",
            "variants_count": 0,
            "segments_count": 0,
            "valid": False,
            "error": "Missing #EXTM3U header",
        }

    variants = sum(1 for line in lines if line.startswith("#EXT-X-STREAM-INF:"))
    segments = sum(1 for line in lines if line.startswith("#EXTINF:"))

    if variants > 0:
        classification = "MASTER"
        validation_status = "HAS_VARIANTS"
    elif segments > 0:
        classification = "MEDIA"
        validation_status = "HAS_SEGMENTS"
    else:
        classification = "UNKNOWN"
        validation_status = "NO_STREAM_TAGS"

    return {
        "classification": classification,
        "validation_status": validation_status,
        "variants_count": variants,
        "segments_count": segments,
        "valid": classification != "UNKNOWN",
        "error": None,
    }


def validate_candidate_url(url: str) -> Dict[str, Any]:
    try:
        parsed = urlparse(url)
    except Exception:
        return {"validity": "INVALID", "reason": "Parse error"}

    if not parsed.scheme or not parsed.netloc:
        return {"validity": "INVALID", "reason": "Missing scheme or netloc"}

    if parsed.scheme not in ("http", "https"):
        return {"validity": "INVALID", "reason": f"Unsupported scheme: {parsed.scheme}"}

    if re.search(r"\{[^{}]+\}", url):
        return {"validity": "TEMPLATE", "reason": "Unresolved placeholder"}

    if re.search(r"(?:[?&][^=&]+=$)", url):
        return {"validity": "INCOMPLETE", "reason": "Empty query parameter"}

    if len(url) > 2048:
        return {"validity": "INVALID", "reason": "URL too long"}

    return {"validity": "CANDIDATE", "reason": None}


# ============================================================
# HTML PARSER
# ============================================================

class PageParser(HTMLParser):
    def __init__(self):
        super().__init__()
        self.links: List[str] = []
        self.title: str = ""
        self.in_title = False

    def handle_starttag(self, tag, attrs):
        attrs = dict(attrs)
        if tag.lower() == "title":
            self.in_title = True
        for key in ("src", "href", "data-src", "data-url", "data-file",
                    "data-hls", "data-stream", "data-src-mp4", "data-playlist"):
            value = attrs.get(key)
            if value:
                self.links.append(value)

    def handle_endtag(self, tag):
        if tag.lower() == "title":
            self.in_title = False

    def handle_data(self, data):
        if self.in_title:
            self.title += data.strip()


# ============================================================
# DATA CLASSES
# ============================================================

@dataclass
class PlaylistInfo:
    url: str
    classification: str = "UNKNOWN"
    validation_status: str = "UNKNOWN"
    variants_count: int = 0
    segments_count: int = 0
    valid: bool = False
    error: Optional[str] = None
    http_status: int = 0
    final_url: str = ""
    content_type: str = ""
    validity: str = "CANDIDATE"
    validity_reason: Optional[str] = None
    content_length: int = 0
    checked_at: str = field(default_factory=timestamp)


# ============================================================
# REGEX
# ============================================================

URL_PATTERN = re.compile(r'''https?://[^\s"'<>\\]+''', re.IGNORECASE)
STREAM_PATTERN = re.compile(
    r'''["']([^"'<>]{1,2000}?\.(?:m3u8|mpd|m3u)(?:\?[^"'<>]*)?)["']''',
    re.IGNORECASE
)


# ============================================================
# WORKER
# ============================================================

class Worker:
    def __init__(self):
        self.results: List[Dict[str, Any]] = []          # рабочие кандидаты
        self.diagnostic_urls: List[Dict[str, Any]] = []  # шаблоны / неполные
        self.seen_streams: Set[str] = set()
        self.seen_pages: Set[str] = set()
        self.master_urls: List[str] = []
        self.master_results: List[Dict[str, Any]] = []
        self.master_seen: Set[str] = set()

        self.domain_semaphore = asyncio.Semaphore(DOMAIN_CONCURRENCY)
        self.master_semaphore = asyncio.Semaphore(MASTER_CONCURRENCY)
        self.page_semaphore = asyncio.Semaphore(PAGE_CONCURRENCY)

        self.stats = defaultdict(lambda: {
            "pages": 0, "streams": 0, "errors": 0, "skipped": 0
        })

        self.lock = asyncio.Lock()
        self.save_lock = asyncio.Lock()
        self.session: Optional[aiohttp.ClientSession] = None

        self._domains_processed = 0
        self._start_time = timestamp()
        self._last_save_count = 0

    def add_stream(self, domain: str, url: str, source: str,
                   title: str = "", status: int = 0) -> None:
        url = normalize_url(url)
        kind = stream_type(url)
        if not kind:
            return

        parsed = urlparse(url)
        if parsed.scheme not in ("http", "https"):
            return
        if not is_allowed_host(parsed.hostname):
            return

        validation = validate_candidate_url(url)

        # Шаблоны и неполные URL — в диагностику, а не в рабочие результаты
        if validation["validity"] != "CANDIDATE":
            self.diagnostic_urls.append({
                "url": url,
                "domain": domain,
                "source": source,
                "validity": validation["validity"],
                "reason": validation["reason"],
                "discovered_at": timestamp(),
            })
            return

        digest = hashlib.sha256(url.encode("utf-8")).hexdigest()
        if digest in self.seen_streams:
            return
        self.seen_streams.add(digest)

        item = {
            "domain": domain,
            "url": url,
            "type": kind,
            "title": (title or "")[:250],
            "source": source,
            "http_status": status,
            "discovered_at": timestamp(),
            "validity": "CANDIDATE",
        }
        self.results.append(item)
        self.stats[domain]["streams"] += 1

        if kind == "HLS" and url not in self.master_seen:
            self.master_seen.add(url)
            self.master_urls.append(url)

        log.info("[FOUND] %-4s | %s", kind, url)

    async def fetch(self, url: str) -> Dict[str, Any]:
        async with self.page_semaphore:
            try:
                timeout = aiohttp.ClientTimeout(total=TIMEOUT, connect=CONNECT_TIMEOUT)
                async with self.session.get(
                    url,
                    timeout=timeout,
                    allow_redirects=True,
                    max_redirects=MAX_REDIRECTS,
                ) as response:

                    status = response.status
                    final_url = str(response.url)
                    content_type = response.headers.get("Content-Type", "")

                    # Читаем тело порциями
                    chunks = []
                    total = 0
                    async for chunk in response.content.iter_chunked(65536):
                        chunks.append(chunk)
                        total += len(chunk)
                        if total > MAX_PAGE_SIZE:
                            return {
                                "status": status,
                                "body": None,
                                "final_url": final_url,
                                "content_type": content_type,
                                "error": "Response too large",
                                "content_length": total,
                            }

                    data = b"".join(chunks)
                    body = data.decode("utf-8", errors="replace")

                    return {
                        "status": status,
                        "body": body,
                        "final_url": final_url,
                        "content_type": content_type,
                        "error": None,
                        "content_length": len(data),
                    }

            except asyncio.TimeoutError:
                return {"status": 0, "body": None, "final_url": url,
                        "content_type": "", "error": "Timeout", "content_length": 0}
            except Exception as exc:
                return {"status": 0, "body": None, "final_url": url,
                        "content_type": "", "error": str(exc), "content_length": 0}

    def extract(self, content: str, base_url: str) -> Set[str]:
        found: Set[str] = set()
        for value in URL_PATTERN.findall(content):
            found.add(normalize_url(value))
        for value in STREAM_PATTERN.findall(content):
            try:
                found.add(normalize_url(urljoin(base_url, value)))
            except Exception:
                continue
        return found

    async def inspect_page(self, domain: str, url: str) -> List[str]:
        if url in self.seen_pages or len(self.seen_pages) >= MAX_TOTAL_PAGES:
            return []
        self.seen_pages.add(url)

        result = await self.fetch(url)
        body = result.get("body")
        status = result.get("status", 0)
        final_url = result.get("final_url", url)

        # Проверяем HTTP-статус
        if status >= 400 or body is None:
            self.stats[domain]["errors"] += 1
            return []

        # Проверяем, что после редиректа хост всё ещё разрешён
        try:
            final_host = urlparse(final_url).hostname
            if not is_allowed_host(final_host):
                log.debug("[REDIRECT BLOCKED] %s → %s", url, final_url)
                self.stats[domain]["errors"] += 1
                return []
        except Exception:
            self.stats[domain]["errors"] += 1
            return []

        self.stats[domain]["pages"] += 1

        parser = PageParser()
        try:
            parser.feed(body)
        except Exception:
            pass

        found = self.extract(body, url)
        for link in parser.links:
            try:
                found.add(normalize_url(urljoin(url, link)))
            except Exception:
                continue

        for candidate in found:
            if stream_type(candidate):
                self.add_stream(domain, candidate, url, parser.title, status)

        return list(found)

    async def inspect_domain(self, domain: str) -> None:
        log.info("[DOMAIN] %s", domain)

        if not await safe_public_host(domain):
            log.warning("[SKIP] DNS unavailable or non-public: %s", domain)
            self.stats[domain]["skipped"] += 1
            self.stats[domain]["errors"] += 1
            return

        initial = [f"https://{domain}/", f"http://{domain}/"]
        discovered_pages: List[str] = []

        for start in initial:
            found = await self.inspect_page(domain, start)
            for cand in found:
                parsed = urlparse(cand)
                if (parsed.hostname and parsed.hostname.lower() == domain
                        and not stream_type(cand)):
                    discovered_pages.append(cand)

        for page in list(dict.fromkeys(discovered_pages))[:MAX_PAGES_PER_DOMAIN]:
            await self.inspect_page(domain, page)

    async def process_domain(self, index: int, domain: str) -> None:
        async with self.domain_semaphore:
            try:
                await self.inspect_domain(domain)
            except Exception:
                log.exception("DOMAIN ERROR: %s", domain)
                self.stats[domain]["errors"] += 1
            finally:
                self._domains_processed += 1

                # Периодическое сохранение по SAVE_INTERVAL
                if (self._domains_processed - self._last_save_count) >= SAVE_INTERVAL:
                    async with self.save_lock:
                        self.save_results()
                        self._last_save_count = self._domains_processed

    async def inspect_master_playlist(self, url: str) -> PlaylistInfo:
        validation = validate_candidate_url(url)
        result = await self.fetch(url)

        body = result.get("body")
        status = result.get("status", 0)
        final_url = result.get("final_url", url)
        content_type = result.get("content_type", "")
        fetch_error = result.get("error")
        content_length = result.get("content_length", 0)

        # Проверка final_url после редиректа
        try:
            final_host = urlparse(final_url).hostname
            if not is_allowed_host(final_host):
                return PlaylistInfo(
                    url=url,
                    classification="UNKNOWN",
                    validation_status="REDIRECT_BLOCKED",
                    valid=False,
                    error="Redirected to disallowed host",
                    http_status=status,
                    final_url=final_url,
                    content_type=content_type,
                    validity=validation["validity"],
                    validity_reason=validation["reason"],
                    content_length=content_length,
                )
        except Exception:
            pass

        if body is None or status >= 400:
            return PlaylistInfo(
                url=url,
                classification="UNKNOWN",
                validation_status="HTTP_ERROR",
                valid=False,
                error=fetch_error or f"HTTP {status}",
                http_status=status,
                final_url=final_url,
                content_type=content_type,
                validity=validation["validity"],
                validity_reason=validation["reason"],
                content_length=content_length,
            )

        cls = classify_hls_playlist(body)

        return PlaylistInfo(
            url=url,
            classification=cls["classification"],
            validation_status=cls["validation_status"],
            variants_count=cls["variants_count"],
            segments_count=cls["segments_count"],
            valid=cls["valid"],
            error=cls["error"] or fetch_error,
            http_status=status,
            final_url=final_url,
            content_type=content_type,
            validity=validation["validity"],
            validity_reason=validation["reason"],
            content_length=content_length,
        )

    async def process_master(self, url: str) -> None:
        async with self.master_semaphore:
            try:
                info = await self.inspect_master_playlist(url)
                record = {
                    "url": info.url,
                    "final_url": info.final_url,
                    "classification": info.classification,
                    "validation_status": info.validation_status,
                    "variants_count": info.variants_count,
                    "segments_count": info.segments_count,
                    "valid": info.valid,
                    "error": info.error,
                    "http_status": info.http_status,
                    "content_type": info.content_type,
                    "validity": info.validity,
                    "validity_reason": info.validity_reason,
                    "content_length": info.content_length,
                    "checked_at": info.checked_at,
                }
                async with self.lock:
                    self.master_results.append(record)

                # Периодическое сохранение во время фазы 2
                if len(self.master_results) % 15 == 0:
                    async with self.save_lock:
                        self.save_results()

                log.info(
                    "[MASTER] %-7s | %-12s | var=%-3d | seg=%-4d | st=%-3d | %s",
                    info.classification,
                    info.validation_status,
                    info.variants_count,
                    info.segments_count,
                    info.http_status,
                    url,
                )
            except Exception:
                log.exception("MASTER ERROR: %s", url)

    def save_results(self) -> None:
        # M3U — только рабочие кандидаты
        try:
            with (OUTPUT / "streams.m3u").open("w", encoding="utf-8") as f:
                f.write("#EXTM3U\n")
                for item in self.results:
                    name = (item.get("title") or item.get("domain") or "unknown")
                    name = name.replace("\n", " ").replace("\r", " ")
                    f.write(f'#EXTINF:-1 group-title="DISCOVERED",{name}\n')
                    f.write(item["url"] + "\n")
        except Exception as e:
            log.error("streams.m3u write error: %s", e)

        # CSV
        try:
            fields = ["domain", "url", "type", "title", "source",
                      "http_status", "discovered_at", "validity"]
            with (OUTPUT / "streams.csv").open("w", encoding="utf-8-sig", newline="") as f:
                writer = csv.DictWriter(f, fieldnames=fields, extrasaction="ignore")
                writer.writeheader()
                writer.writerows(self.results)
        except Exception as e:
            log.error("streams.csv write error: %s", e)

        # JSON
        try:
            (OUTPUT / "streams.json").write_text(
                json.dumps(self.results, ensure_ascii=False, indent=2), encoding="utf-8"
            )
        except Exception as e:
            log.error("streams.json write error: %s", e)

        # Report
        master_stats = Counter(x.get("classification", "UNKNOWN") for x in self.master_results)
        validation_stats = Counter(x.get("validation_status", "UNKNOWN") for x in self.master_results)

        report = {
            "version": VERSION,
            "build_date": BUILD_DATE,
            "source": SOURCE,
            "started_at": self._start_time,
            "updated_at": timestamp(),
            "started_database_size": len(DOMAINS),
            "wildcard_rules": len(WILDCARDS),
            "domains_processed": self._domains_processed,
            "domains_with_stats": len(self.stats),
            "candidate_streams_found": len(self.results),   # явно кандидаты
            "diagnostic_urls_count": len(self.diagnostic_urls),
            "types": {
                k: sum(1 for i in self.results if i.get("type") == k)
                for k in ("HLS", "DASH", "M3U")
            },
            "domain_statistics": dict(self.stats),
            "master_playlists_checked": len(self.master_results),
            "master_classification_stats": dict(master_stats),
            "master_validation_stats": dict(validation_stats),
            "master_results": self.master_results,
            "diagnostic_urls": self.diagnostic_urls,
        }

        try:
            (OUTPUT / "scan_report.json").write_text(
                json.dumps(report, ensure_ascii=False, indent=2), encoding="utf-8"
            )
        except Exception as e:
            log.error("scan_report.json write error: %s", e)

    async def run(self) -> None:
        log.info("=" * 72)
        log.info("M3U DOMAIN DISCOVERY WORKER %s", VERSION)
        log.info("Embedded domains: %s | Wildcards: %s", len(DOMAINS), len(WILDCARDS))
        log.info("Concurrency: domains=%d masters=%d pages=%d",
                 DOMAIN_CONCURRENCY, MASTER_CONCURRENCY, PAGE_CONCURRENCY)
        log.info("=" * 72)

        connector = aiohttp.TCPConnector(
            limit=DOMAIN_CONCURRENCY + MASTER_CONCURRENCY + 20,
            ttl_dns_cache=300,
            enable_cleanup_closed=True,
        )
        headers = {
            "User-Agent": USER_AGENT,
            "Accept": ACCEPT_HEADER,
            "Accept-Language": ACCEPT_LANGUAGE,
        }

        async with aiohttp.ClientSession(connector=connector, headers=headers) as self.session:
            # Phase 1
            log.info("Phase 1: scanning %d domains...", len(DOMAINS))
            tasks = [
                asyncio.create_task(self.process_domain(i, d))
                for i, d in enumerate(DOMAINS, 1)
            ]
            await asyncio.gather(*tasks, return_exceptions=True)

            # Phase 2
            unique_masters = list(dict.fromkeys(self.master_urls))
            if unique_masters:
                log.info("Phase 2: inspecting %d candidates...", len(unique_masters))
                mtasks = [asyncio.create_task(self.process_master(u)) for u in unique_masters]
                await asyncio.gather(*mtasks, return_exceptions=True)
            else:
                log.info("No HLS candidates found.")

        async with self.save_lock:
            self.save_results()

        log.info("=" * 72)
        log.info("FINISHED")
        log.info("Domains processed          : %s", self._domains_processed)
        log.info("Candidate streams found    : %s", len(self.results))
        log.info("Diagnostic (template/etc.) : %s", len(self.diagnostic_urls))
        log.info("Master playlists checked   : %s", len(self.master_results))
        log.info("Output                     : %s", OUTPUT.resolve())
        log.info("=" * 72)


async def main():
    worker = Worker()
    await worker.run()


if __name__ == "__main__":
    try:
        asyncio.run(main())
    except KeyboardInterrupt:
        log.warning("Interrupted. Data saved up to last checkpoint.")
    except Exception:
        log.exception("Fatal error")
        sys.exit(1)