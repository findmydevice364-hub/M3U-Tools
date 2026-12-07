
#!/usr/bin/env python3
# -*- coding: utf-8 -*-

"""
M3U DOMAIN DISCOVERY WORKER + PLAYLIST ANALYZER
Version 3.2 Diagnostic Edition (with VOD separation)

Все требования учтены:
- Раздельная диагностика IPv4 / IPv6
- Повтор при временных DNS-ошибках
- Независимая проверка HTTP и HTTPS
- SafePageParser (защита от склеивания)
- Классификация VOD_OR_FILE для .mp4.m3u8 / .ts.m3u8 и т.п.
- Диагностика HLS_MASTER, HLS_MEDIA, DASH, M3U
- Дедупликация не скрывает разные URL с одинаковым содержимым
- Атомарное сохранение через единый save_lock
- Полная встроенная база доменов без сокращений
- Отдельное хранилище vod_candidates
"""

from __future__ import annotations

import asyncio
import aiohttp
import csv
import hashlib
import ipaddress
import json
import logging
import re
import socket
import sys

from collections import Counter, defaultdict
from dataclasses import dataclass, asdict, field
from datetime import datetime, timezone
from pathlib import Path
from typing import Optional, List, Dict, Any, Set, Tuple
from urllib.parse import urljoin, urlparse, urldefrag
from html.parser import HTMLParser

VERSION = "3.2-diagnostic"

BASE_DIR = Path(__file__).resolve().parent
RESULTS_DIR = BASE_DIR / "results"
RESULTS_DIR.mkdir(parents=True, exist_ok=True)

# ============================================================
# PARAMETERS
# ============================================================

DOMAIN_CONCURRENCY = 45
MASTER_CONCURRENCY = 25
PAGE_CONCURRENCY = 20

REQUEST_TIMEOUT = 15
CONNECT_TIMEOUT = 8
DNS_TIMEOUT = 5
DNS_RETRIES = 2

MAX_RESPONSE_SIZE = 2 * 1024 * 1024
MAX_PAGES_PER_DOMAIN = 20
MAX_TOTAL_PAGES = 50000
MAX_REDIRECTS = 5
SAVE_INTERVAL = 15

HTTP_SCHEMES = {"http", "https"}

USER_AGENT = "M3U-Discovery-Worker/3.2-diagnostic"
ACCEPT_HEADER = "text/html,application/json,application/javascript,*/*"
ACCEPT_LANGUAGE = "ru-RU,ru;q=0.9,en-US;q=0.8,en;q=0.7"

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)-7s] %(message)s",
    datefmt="%Y-%m-%d %H:%M:%S",
)
log = logging.getLogger("M3UWorker")


# ============================================================
# COMPLETE EMBEDDED DOMAIN DATABASE — FULL, NO CUTS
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
    return sorted(entries | wildcards), sorted(wildcards)


DOMAINS, WILDCARDS = load_database()


# ============================================================
# UTILS
# ============================================================

def now() -> str:
    return datetime.now(timezone.utc).isoformat()


def sha256(value: str) -> str:
    return hashlib.sha256(value.encode("utf-8", errors="replace")).hexdigest()


def normalize_host(host: Optional[str]) -> str:
    return (host or "").strip().lower().rstrip(".")


FILE_PLAYLIST_SUFFIXES = (
    ".mp4.m3u8",
    ".m4v.m3u8",
    ".mkv.m3u8",
    ".avi.m3u8",
    ".mov.m3u8",
    ".webm.m3u8",
    ".ts.m3u8",
    ".m2ts.m3u8",
    ".mpg.m3u8",
    ".mpeg.m3u8",
    ".wmv.m3u8",
    ".flv.m3u8",
    ".3gp.m3u8",
)

FILE_SUFFIXES = (
    ".mp4",
    ".m4v",
    ".mkv",
    ".avi",
    ".mov",
    ".webm",
    ".ts",
    ".m2ts",
    ".mpg",
    ".mpeg",
    ".wmv",
    ".flv",
    ".3gp",
)


def stream_type(url: str) -> Optional[str]:
    try:
        path = urlparse(url).path.lower()
    except Exception:
        return None

    # Плейлисты, замаскированные под отдельные видеофайлы
    if path.endswith(FILE_PLAYLIST_SUFFIXES):
        return "VOD_OR_FILE"

    # Прямые ссылки на видеофайлы
    if path.endswith(FILE_SUFFIXES):
        return "VOD_OR_FILE"

    if path.endswith(".m3u8"):
        return "HLS"

    if path.endswith(".mpd"):
        return "DASH"

    if path.endswith(".m3u"):
        return "M3U"

    return None


def is_vod_or_file(url: str) -> bool:
    return stream_type(url) == "VOD_OR_FILE"


def normalize_url(url: str) -> str:
    try:
        cleaned = urldefrag(url.strip())[0]
        cleaned = re.sub(r'\]https?:', ' https:', cleaned, flags=re.IGNORECASE)
        return cleaned.rstrip(".,;\"')]}>")
    except Exception:
        return url.strip()


def is_allowed_host(host: Optional[str]) -> bool:
    if not host:
        return False
    host = normalize_host(host)
    if host in DOMAINS:
        return True
    for w in WILDCARDS:
        if host == w or host.endswith("." + w):
            return True
    return False


def valid_url(url: str) -> bool:
    try:
        parsed = urlparse(url)
        if parsed.scheme.lower() not in HTTP_SCHEMES:
            return False
        if not parsed.hostname:
            return False
        if parsed.username or parsed.password:
            return False
        if len(url) > 8192:
            return False
        if "{" in url or "}" in url:
            return False
        if re.search(r'\]https?:|https?:/[a-z0-9]', url, re.IGNORECASE):
            return False
        return True
    except Exception:
        return False


# ============================================================
# DETAILED DNS (IPv4 + IPv6 независимо)
# ============================================================

async def resolve_public_host(host: str, retries: int = 2) -> dict:
    result = {
        "host": host,
        "status": "UNKNOWN",
        "ipv4": [],
        "ipv6": [],
        "errors": [],
        "attempts": 0,
    }

    if not host:
        result["status"] = "INVALID_HOST"
        return result

    loop = asyncio.get_running_loop()
    families = [(socket.AF_INET, "ipv4"), (socket.AF_INET6, "ipv6")]

    for family, field in families:
        success = False
        for attempt in range(retries + 1):
            result["attempts"] += 1
            try:
                records = await asyncio.wait_for(
                    loop.getaddrinfo(host, None, family=family, type=socket.SOCK_STREAM),
                    timeout=DNS_TIMEOUT,
                )
                addresses = sorted({item[4][0].split("%")[0] for item in records})
                for address in addresses:
                    ip = ipaddress.ip_address(address)
                    if not ip.is_global:
                        result["errors"].append(f"{field}: NON_PUBLIC_IP:{address}")
                        continue
                    result[field].append(address)
                success = True
                break
            except asyncio.TimeoutError:
                error = "DNS_TIMEOUT"
            except socket.gaierror as exc:
                errno = getattr(exc, "errno", None)
                if errno == socket.EAI_AGAIN:
                    error = "DNS_TEMPORARY"
                elif errno == socket.EAI_NONAME:
                    error = "DNS_NXDOMAIN"
                else:
                    error = f"DNS_ERROR:{errno}"
            except OSError as exc:
                error = f"OS_ERROR:{type(exc).__name__}"

            result["errors"].append(f"{field}: {error}: attempt={attempt + 1}")
            if attempt < retries:
                await asyncio.sleep(0.5 * (attempt + 1))

        if not success:
            continue

    all_addresses = result["ipv4"] + result["ipv6"]

    if result["errors"] and not all_addresses:
        if any("DNS_TIMEOUT" in e or "DNS_TEMPORARY" in e for e in result["errors"]):
            result["status"] = "TEMPORARY_DNS_FAILURE"
        elif any("DNS_NXDOMAIN" in e for e in result["errors"]):
            result["status"] = "NXDOMAIN"
        elif any("NON_PUBLIC_IP" in e for e in result["errors"]):
            result["status"] = "NON_PUBLIC"
        else:
            result["status"] = "DNS_FAILURE"
    elif any("NON_PUBLIC_IP" in e for e in result["errors"]):
        result["status"] = "NON_PUBLIC"
    elif all_addresses:
        result["status"] = "PUBLIC"
    else:
        result["status"] = "NO_ADDRESS"

    return result


# ============================================================
# DATA CLASSES
# ============================================================

@dataclass
class Reference:
    url: str
    host: str
    type: str
    source_tag: str


@dataclass
class Diagnostic:
    url: str
    final_url: str = ""
    http_status: int = 0
    content_type: str = ""
    content_length: int = 0
    playlist_type: str = "UNKNOWN"
    validation_status: str = "UNKNOWN"
    variants_count: int = 0
    iframe_variants_count: int = 0
    segments_count: int = 0
    nested_count: int = 0
    duration_seconds: float = 0.0
    content_hash: str = ""
    content_hash_duplicate: bool = False
    references: Optional[List[Dict]] = None
    error: Optional[str] = None
    checked_at: str = field(default_factory=now)
    has_extm3u: bool = False
    is_vod_or_file: bool = False


# ============================================================
# PLAYLIST PARSER
# ============================================================

class PlaylistParser:
    URI_PATTERN = re.compile(r'\bURI\s*=\s*"([^"]+)"', re.IGNORECASE)
    DURATION_PATTERN = re.compile(r"^#EXTINF:([0-9]+(?:\.[0-9]+)?)", re.IGNORECASE)

    URI_TAGS = {
        "#EXT-X-MEDIA:", "#EXT-X-I-FRAME-STREAM-INF:", "#EXT-X-KEY:",
        "#EXT-X-MAP:", "#EXT-X-SESSION-KEY:", "#EXT-X-SESSION-DATA:",
        "#EXT-X-PART:", "#EXT-X-PRELOAD-HINT:", "#EXT-X-RENDITION-REPORT:",
    }

    @staticmethod
    def reference_type(url: str) -> str:
        kind = stream_type(url)
        if kind == "VOD_OR_FILE":
            return "VOD_OR_FILE"
        if kind == "HLS":
            return "HLS"
        if kind == "DASH":
            return "DASH"
        if kind == "M3U":
            return "M3U"
        return "OTHER"

    def extract_references(self, body: str, base_url: str) -> List[Reference]:
        references = []
        seen = set()
        pending_variant = False

        for raw in body.splitlines():
            line = raw.strip()
            if not line:
                continue
            if line.startswith("#EXT-X-STREAM-INF:"):
                pending_variant = True
                continue
            if line.startswith("#"):
                tag = line.split(":", 1)[0] + ":"
                if tag in self.URI_TAGS:
                    match = self.URI_PATTERN.search(line)
                    if match:
                        raw_uri = match.group(1).strip()
                        target = urljoin(base_url, raw_uri)
                        if valid_url(target) and target not in seen:
                            parsed = urlparse(target)
                            references.append(Reference(
                                url=target, host=parsed.hostname or "",
                                type=self.reference_type(target), source_tag=tag,
                            ))
                            seen.add(target)
                continue

            target = urljoin(base_url, line)
            if valid_url(target) and target not in seen:
                parsed = urlparse(target)
                references.append(Reference(
                    url=target, host=parsed.hostname or "",
                    type=self.reference_type(target),
                    source_tag="STREAM_VARIANT" if pending_variant else "PLAYLIST_ENTRY",
                ))
                seen.add(target)
            pending_variant = False
        return references

    def analyze(self, url: str, body: str, status: int,
                content_type: str, final_url: str) -> Diagnostic:

        result = Diagnostic(
            url=url, final_url=final_url, http_status=status,
            content_type=content_type, checked_at=now(),
            is_vod_or_file=is_vod_or_file(url),
        )

        encoded = body.encode("utf-8", errors="replace")
        result.content_length = len(encoded)
        result.content_hash = sha256(body)

        if len(encoded) > MAX_RESPONSE_SIZE:
            result.playlist_type = "INVALID"
            result.validation_status = "SIZE_LIMIT"
            return result

        if not 200 <= status < 300:
            result.validation_status = "HTTP_ERROR"
            result.error = f"HTTP {status}"
            return result

        lines = [line.strip() for line in body.splitlines() if line.strip()]
        if not lines:
            result.validation_status = "EMPTY"
            return result

        if re.search(r"<MPD(?:\s|>)", body, re.IGNORECASE):
            result.playlist_type = "DASH"
            result.validation_status = "MPD_DETECTED"
            return result

        if lines[0].upper() != "#EXTM3U":
            result.validation_status = "NO_EXTM3U"
            return result

        result.has_extm3u = True
        result.variants_count = sum(line.upper().startswith("#EXT-X-STREAM-INF:") for line in lines)
        result.iframe_variants_count = sum(
            line.upper().startswith("#EXT-X-I-FRAME-STREAM-INF:") for line in lines
        )
        result.variants_count += result.iframe_variants_count
        result.segments_count = sum(line.upper().startswith("#EXTINF:") for line in lines)

        for line in lines:
            match = self.DURATION_PATTERN.match(line)
            if match:
                try:
                    result.duration_seconds += float(match.group(1))
                except ValueError:
                    pass
        result.duration_seconds = round(result.duration_seconds, 3)

        references = self.extract_references(body, final_url)
        result.references = [asdict(item) for item in references]
        result.nested_count = len(references)

        has_master = result.variants_count > 0
        has_media_tags = any(
            line.upper().startswith((
                "#EXT-X-TARGETDURATION:", "#EXT-X-MEDIA-SEQUENCE:",
                "#EXT-X-ENDLIST", "#EXT-X-PART-INF:",
            )) for line in lines
        )

        if result.is_vod_or_file:
            result.playlist_type = "VOD_OR_FILE"
            result.validation_status = "VOD_MARKER_DETECTED"
        elif has_master:
            result.playlist_type = "HLS_MASTER"
            result.validation_status = "MASTER_TAGS_FOUND"
        elif has_media_tags:
            result.playlist_type = "HLS_MEDIA"
            result.validation_status = "MEDIA_TAGS_FOUND" if result.segments_count else "MEDIA_STRUCTURE_FOUND"
        elif result.segments_count:
            result.playlist_type = "M3U"
            result.validation_status = "M3U_ENTRIES_FOUND"
        else:
            result.playlist_type = "UNKNOWN_M3U8"
            result.validation_status = "NO_STREAM_TAGS"

        return result


# ============================================================
# SAFE PAGE PARSER
# ============================================================

class SafePageParser(HTMLParser):
    ATTRIBUTES = {
        "href", "src", "data-src", "data-url", "content",
        "data-file", "data-hls", "data-stream", "data-playlist",
    }

    def __init__(self):
        super().__init__(convert_charrefs=True)
        self.urls = set()
        self.title = ""
        self.in_title = False

    def handle_starttag(self, tag, attrs):
        if tag.lower() == "title":
            self.in_title = True
        for name, value in attrs:
            if not value:
                continue
            name = name.lower()
            if name in self.ATTRIBUTES:
                value = value.strip()
                if value.startswith(("http://", "https://", "//", "/")):
                    self.urls.add(value)

    def handle_startendtag(self, tag, attrs):
        self.handle_starttag(tag, attrs)

    def handle_endtag(self, tag):
        if tag.lower() == "title":
            self.in_title = False

    def handle_data(self, data):
        if self.in_title:
            self.title += data.strip()
        for match in re.findall(r'https?://[^\s<>"\']+', data, flags=re.IGNORECASE):
            self.urls.add(match.rstrip(".,;)]}"))


# ============================================================
# REGEX
# ============================================================

URL_PATTERN = re.compile(r'''https?://[^\s"'<>\\]+''', re.IGNORECASE)
STREAM_PATTERN = re.compile(
    r'''["']([^"'<>]{1,2000}?\.(?:m3u8|mpd|m3u)(?:\?[^"'<>]*)?)["']''',
    re.IGNORECASE
)


# ============================================================
# MAIN WORKER
# ============================================================

class Worker:
    def __init__(self):
        self.results: List[Dict[str, Any]] = []
        self.vod_candidates: List[Dict[str, Any]] = []
        self.diagnostic_urls: List[Dict[str, Any]] = []
        self.playlist_diagnostics: List[Dict[str, Any]] = []
        self.scan_errors: List[Dict[str, Any]] = []
        self.nested_all: List[Dict[str, Any]] = []
        self.skip_details: List[Dict[str, Any]] = []

        self.seen_streams: Set[str] = set()
        self.seen_vod: Set[str] = set()
        self.seen_pages: Set[str] = set()
        self.seen_hashes: Set[str] = set()
        self.master_urls: List[str] = []
        self.master_seen: Set[str] = set()

        self.domain_semaphore = asyncio.Semaphore(DOMAIN_CONCURRENCY)
        self.master_semaphore = asyncio.Semaphore(MASTER_CONCURRENCY)
        self.page_semaphore = asyncio.Semaphore(PAGE_CONCURRENCY)

        self.stats = defaultdict(lambda: {"pages": 0, "streams": 0, "errors": 0, "skipped": 0})
        self.dns_statistics = defaultdict(int)
        self.protocol_statistics = defaultdict(int)
        self.extraction_errors = []

        self.lock = asyncio.Lock()
        self.save_lock = asyncio.Lock()
        self.dns_lock = asyncio.Lock()
        self.pages_lock = asyncio.Lock()

        self.session: Optional[aiohttp.ClientSession] = None
        self.parser = PlaylistParser()

        self._domains_processed = 0
        self._last_save_count = 0
        self._start_time = now()
        self.processed = 0
        self.errors = 0
        self.rejected = 0

    async def check_domain_dns(self, domain: str) -> bool:
        result = await resolve_public_host(domain)
        async with self.dns_lock:
            self.dns_statistics[result["status"]] += 1
            if result["status"] != "PUBLIC":
                self.skip_details.append({
                    "domain": domain,
                    "reason": result["status"],
                    "ipv4": result["ipv4"],
                    "ipv6": result["ipv6"],
                    "errors": result["errors"],
                    "attempts": result["attempts"],
                    "at": now(),
                })
        if result["status"] != "PUBLIC":
            log.warning("[DNS %s] %s | IPv4=%s IPv6=%s",
                        result["status"], domain, result["ipv4"], result["ipv6"])
            return False
        log.info("[DNS OK] %s | IPv4=%d IPv6=%d",
                 domain, len(result["ipv4"]), len(result["ipv6"]))
        return True

    def add_stream(
        self,
        domain: str,
        url: str,
        source: str,
        title: str = "",
        status: int = 0,
    ) -> None:

        url = normalize_url(url)
        kind = stream_type(url)

        if not kind:
            return

        parsed = urlparse(url)

        if parsed.scheme not in HTTP_SCHEMES:
            return

        if not is_allowed_host(parsed.hostname):
            return

        if not valid_url(url):
            self.diagnostic_urls.append({
                "url": url,
                "domain": domain,
                "source": source,
                "validity": "INVALID",
                "reason": "Failed URL validation",
                "discovered_at": now(),
            })
            return

        digest = sha256(url)

        if kind == "VOD_OR_FILE":
            if digest in self.seen_vod:
                return

            self.seen_vod.add(digest)

            self.vod_candidates.append({
                "domain": domain,
                "url": url,
                "type": "VOD_OR_FILE",
                "title": (title or "")[:250],
                "source": source,
                "http_status": status,
                "discovered_at": now(),
                "validity": "CANDIDATE",
            })

            log.info("[VOD] %s", url)
            return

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
            "discovered_at": now(),
            "validity": "CANDIDATE",
        }

        self.results.append(item)
        self.stats[domain]["streams"] += 1

        # Диагностируем все форматы: HLS, DASH, M3U
        if url not in self.master_seen:
            self.master_seen.add(url)
            self.master_urls.append(url)

        log.info("[FOUND] %-4s | %s", kind, url)

    async def fetch(self, url: str) -> Dict[str, Any]:
        async with self.page_semaphore:
            try:
                timeout = aiohttp.ClientTimeout(total=REQUEST_TIMEOUT, connect=CONNECT_TIMEOUT)
                async with self.session.get(
                    url, timeout=timeout,
                    allow_redirects=True, max_redirects=MAX_REDIRECTS
                ) as response:
                    status = response.status
                    final_url = str(response.url)
                    content_type = response.headers.get("Content-Type", "")

                    try:
                        final_host = urlparse(final_url).hostname
                        if not is_allowed_host(final_host):
                            return {
                                "status": status, "body": "",
                                "content_type": content_type, "final_url": final_url,
                                "error": "Redirected to disallowed host"
                            }
                    except Exception:
                        pass

                    chunks = []
                    size = 0
                    async for chunk in response.content.iter_chunked(65536):
                        size += len(chunk)
                        if size > MAX_RESPONSE_SIZE:
                            return {
                                "status": status, "body": "",
                                "content_type": content_type, "final_url": final_url,
                                "error": "Response size limit exceeded"
                            }
                        chunks.append(chunk)

                    raw = b"".join(chunks)
                    body = raw.decode(response.charset or "utf-8", errors="replace")
                    return {
                        "status": status, "body": body,
                        "content_type": content_type, "final_url": final_url,
                        "error": None
                    }
            except asyncio.TimeoutError:
                return {"status": 0, "body": "", "content_type": "",
                        "final_url": url, "error": "Timeout"}
            except Exception as exc:
                return {"status": 0, "body": "", "content_type": "",
                        "final_url": url, "error": str(exc)[:300]}

    def extract(self, content: str, base_url: str) -> Set[str]:
        found: Set[str] = set()
        for v in URL_PATTERN.findall(content):
            cleaned = normalize_url(v)
            if valid_url(cleaned):
                found.add(cleaned)
        for v in STREAM_PATTERN.findall(content):
            try:
                cleaned = normalize_url(urljoin(base_url, v))
                if valid_url(cleaned):
                    found.add(cleaned)
            except Exception:
                continue
        return found

    async def inspect_page(self, domain: str, url: str) -> List[str]:
        async with self.pages_lock:
            if url in self.seen_pages or len(self.seen_pages) >= MAX_TOTAL_PAGES:
                return []
            self.seen_pages.add(url)

        result = await self.fetch(url)
        body = result.get("body")
        status = result.get("status", 0)
        final_url = result.get("final_url", url)

        if status >= 400 or not body:
            self.stats[domain]["errors"] += 1
            return []

        self.stats[domain]["pages"] += 1

        parser = SafePageParser()
        try:
            parser.feed(body)
        except Exception as exc:
            self.extraction_errors.append({"url": url, "error": str(exc), "at": now()})

        found = self.extract(body, url)
        for raw_url in sorted(parser.urls):
            try:
                absolute = normalize_url(urljoin(url, raw_url))
                if valid_url(absolute):
                    found.add(absolute)
            except Exception:
                continue

        for candidate in found:
            if stream_type(candidate):
                self.add_stream(domain, candidate, url, parser.title, status)

        return list(found)

    async def inspect_domain(self, domain: str) -> None:
        log.info("[DOMAIN] %s", domain)

        if not await self.check_domain_dns(domain):
            self.stats[domain]["skipped"] += 1
            self.stats[domain]["errors"] += 1
            return

        discovered: List[str] = []

        for scheme in ("https", "http"):
            page_url = f"{scheme}://{domain}/"
            try:
                found = await self.inspect_page(domain, page_url)
                self.protocol_statistics[f"{scheme}_response"] += 1
                for cand in found:
                    p = urlparse(cand)
                    if p.hostname and p.hostname.lower() == domain and not stream_type(cand):
                        discovered.append(cand)
            except Exception as exc:
                self.protocol_statistics[f"{scheme}_error"] += 1
                log.warning("[%s ERROR] %s: %s", scheme.upper(), domain, str(exc))

        for page in list(dict.fromkeys(discovered))[:MAX_PAGES_PER_DOMAIN]:
            await self.inspect_page(domain, page)

    async def process_domain(self, index: int, domain: str) -> None:
        async with self.domain_semaphore:
            try:
                await self.inspect_domain(domain)
            except Exception as exc:
                log.exception("DOMAIN ERROR: %s", domain)
                self.stats[domain]["errors"] += 1
                self.scan_errors.append({
                    "type": "domain", "target": domain,
                    "error": str(exc), "at": now(),
                })
            finally:
                self._domains_processed += 1
                if (self._domains_processed - self._last_save_count) >= SAVE_INTERVAL:
                    async with self.save_lock:
                        await self.save_results()
                        self._last_save_count = self._domains_processed

    async def process_master(self, url: str) -> None:
        async with self.master_semaphore:
            try:
                result = await self.fetch(url)
                body = result.get("body") or ""
                status = result.get("status", 0)
                final_url = result.get("final_url", url)
                content_type = result.get("content_type", "")
                error = result.get("error")

                if error:
                    self.errors += 1
                    diagnostic = Diagnostic(
                        url=url, final_url=final_url, http_status=status,
                        content_type=content_type, validation_status="FETCH_ERROR",
                        error=error, checked_at=now(),
                        is_vod_or_file=is_vod_or_file(url),
                    )
                else:
                    diagnostic = self.parser.analyze(
                        url=url, body=body, status=status,
                        content_type=content_type, final_url=final_url,
                    )

                async with self.lock:
                    if diagnostic.content_hash and diagnostic.content_hash in self.seen_hashes:
                        diagnostic.content_hash_duplicate = True
                    elif diagnostic.content_hash:
                        self.seen_hashes.add(diagnostic.content_hash)

                    self.playlist_diagnostics.append(asdict(diagnostic))
                    self.processed += 1

                    if diagnostic.references:
                        for ref in diagnostic.references:
                            self.nested_all.append({"parent_url": url, **ref})

                if self.processed % SAVE_INTERVAL == 0:
                    async with self.save_lock:
                        await self.save_results()

                log.info(
                    "[DIAG] %-12s | %-18s | var=%-3d seg=%-4d nested=%-3d | %s",
                    diagnostic.playlist_type, diagnostic.validation_status,
                    diagnostic.variants_count, diagnostic.segments_count,
                    diagnostic.nested_count, url,
                )

            except Exception as exc:
                log.exception("MASTER DIAG ERROR: %s", url)
                self.scan_errors.append({
                    "type": "playlist", "target": url,
                    "error": str(exc), "at": now(),
                })

    async def save_results(self) -> None:
        # streams.m3u — только не-VOD кандидаты
        try:
            with (RESULTS_DIR / "streams.m3u").open("w", encoding="utf-8") as f:
                f.write("#EXTM3U\n")
                for item in self.results:
                    name = (item.get("title") or item.get("domain") or "unknown").replace("\n", " ")
                    f.write(f'#EXTINF:-1 group-title="DISCOVERED",{name}\n')
                    f.write(item["url"] + "\n")
        except Exception as e:
            log.error("streams.m3u: %s", e)

        # streams.csv
        try:
            fields = ["domain", "url", "type", "title", "source",
                      "http_status", "discovered_at", "validity"]
            with (RESULTS_DIR / "streams.csv").open("w", encoding="utf-8-sig", newline="") as f:
                w = csv.DictWriter(f, fieldnames=fields, extrasaction="ignore")
                w.writeheader()
                w.writerows(self.results)
        except Exception as e:
            log.error("streams.csv: %s", e)

        # streams.json
        try:
            (RESULTS_DIR / "streams.json").write_text(
                json.dumps(self.results, ensure_ascii=False, indent=2), encoding="utf-8"
            )
        except Exception as e:
            log.error("streams.json: %s", e)

        # vod_candidates.json
        try:
            (RESULTS_DIR / "vod_candidates.json").write_text(
                json.dumps(self.vod_candidates, ensure_ascii=False, indent=2),
                encoding="utf-8",
            )
        except Exception as e:
            log.error("vod_candidates.json: %s", e)

        # playlist_diagnostics.json
        try:
            (RESULTS_DIR / "playlist_diagnostics.json").write_text(
                json.dumps(self.playlist_diagnostics, ensure_ascii=False, indent=2), encoding="utf-8"
            )
        except Exception as e:
            log.error("playlist_diagnostics.json: %s", e)

        # nested_references.json
        try:
            (RESULTS_DIR / "nested_references.json").write_text(
                json.dumps(self.nested_all, ensure_ascii=False, indent=2), encoding="utf-8"
            )
        except Exception as e:
            log.error("nested_references.json: %s", e)

        # scan_skipped.json
        try:
            skip_report = {
                "total_skipped": len(self.skip_details),
                "dns_statistics": dict(self.dns_statistics),
                "protocol_statistics": dict(self.protocol_statistics),
                "skipped_domains": self.skip_details,
            }
            (RESULTS_DIR / "scan_skipped.json").write_text(
                json.dumps(skip_report, ensure_ascii=False, indent=2), encoding="utf-8"
            )
        except Exception as e:
            log.error("scan_skipped.json: %s", e)

        # playlist_diagnostics.csv
        try:
            if self.playlist_diagnostics:
                fields = list(self.playlist_diagnostics[0].keys())
                with (RESULTS_DIR / "playlist_diagnostics.csv").open(
                    "w", encoding="utf-8-sig", newline=""
                ) as f:
                    w = csv.DictWriter(f, fieldnames=fields, extrasaction="ignore")
                    w.writeheader()
                    w.writerows(self.playlist_diagnostics)
        except Exception as e:
            log.error("playlist_diagnostics.csv: %s", e)

        # scan_report.json
        try:
            types = Counter(x.get("playlist_type") for x in self.playlist_diagnostics)
            statuses = Counter(x.get("validation_status") for x in self.playlist_diagnostics)

            live_candidates = sum(1 for x in self.playlist_diagnostics
                                  if x.get("playlist_type") in ("HLS_MASTER", "HLS_MEDIA", "M3U", "DASH")
                                  and not x.get("is_vod_or_file"))
            vod_count = sum(1 for x in self.playlist_diagnostics if x.get("is_vod_or_file"))

            report = {
                "version": VERSION,
                "started_at": self._start_time,
                "updated_at": now(),
                "database_size": len(DOMAINS),
                "wildcard_rules": len(WILDCARDS),
                "domains_processed": self._domains_processed,
                "candidate_streams_found": len(self.results),
                "vod_candidates_found": len(self.vod_candidates),
                "vod_candidates_by_type": dict(Counter(x.get("type") for x in self.vod_candidates)),
                "playlist_diagnostics_count": len(self.playlist_diagnostics),
                "live_candidates": live_candidates,
                "vod_or_file_count": vod_count,
                "nested_references_count": len(self.nested_all),
                "skipped_domains_count": len(self.skip_details),
                "dns_statistics": dict(self.dns_statistics),
                "protocol_statistics": dict(self.protocol_statistics),
                "errors_count": len(self.scan_errors),
                "extraction_errors_count": len(self.extraction_errors),
                "classification": dict(types),
                "validation": dict(statuses),
                "domain_statistics": dict(self.stats),
            }
            (RESULTS_DIR / "scan_report.json").write_text(
                json.dumps(report, ensure_ascii=False, indent=2), encoding="utf-8"
            )
        except Exception as e:
            log.error("scan_report.json: %s", e)

        # scan_errors.json
        try:
            (RESULTS_DIR / "scan_errors.json").write_text(
                json.dumps(self.scan_errors + self.extraction_errors, ensure_ascii=False, indent=2),
                encoding="utf-8"
            )
        except Exception as e:
            log.error("scan_errors.json: %s", e)

    async def run(self) -> None:
        log.info("=" * 72)
        log.info("M3U DOMAIN DISCOVERY + PLAYLIST ANALYZER %s", VERSION)
        log.info("Domains in database: %d | Wildcards: %d", len(DOMAINS), len(WILDCARDS))
        log.info("Concurrency → domains=%d | masters=%d | pages=%d",
                 DOMAIN_CONCURRENCY, MASTER_CONCURRENCY, PAGE_CONCURRENCY)
        log.info("=" * 72)

        connector = aiohttp.TCPConnector(
            limit=DOMAIN_CONCURRENCY + MASTER_CONCURRENCY + 30,
            ttl_dns_cache=300,
            enable_cleanup_closed=True,
        )
        headers = {
            "User-Agent": USER_AGENT,
            "Accept": ACCEPT_HEADER,
            "Accept-Language": ACCEPT_LANGUAGE,
        }

        async with aiohttp.ClientSession(connector=connector, headers=headers) as self.session:
            log.info("Phase 1: scanning %d domains...", len(DOMAINS))
            tasks = [
                asyncio.create_task(self.process_domain(i, d))
                for i, d in enumerate(DOMAINS, 1)
            ]
            await asyncio.gather(*tasks, return_exceptions=True)

            unique = list(dict.fromkeys(self.master_urls))
            if unique:
                log.info("Phase 2: diagnosing %d playlist candidates...", len(unique))
                mtasks = [asyncio.create_task(self.process_master(u)) for u in unique]
                await asyncio.gather(*mtasks, return_exceptions=True)
            else:
                log.info("No playlist candidates for diagnostics.")

        async with self.save_lock:
            await self.save_results()

        log.info("=" * 72)
        log.info("SCAN COMPLETED")
        log.info("Domains processed          : %d", self._domains_processed)
        log.info("Candidate streams found    : %d", len(self.results))
        log.info("VOD candidates found       : %d", len(self.vod_candidates))
        log.info("Playlist diagnostics       : %d", len(self.playlist_diagnostics))
        log.info("Nested references          : %d", len(self.nested_all))
        log.info("Skipped domains            : %d", len(self.skip_details))
        log.info("DNS statistics             : %s", dict(self.dns_statistics))
        log.info("Protocol statistics        : %s", dict(self.protocol_statistics))
        log.info("Errors recorded            : %d", len(self.scan_errors))
        log.info("Output directory           : %s", RESULTS_DIR.resolve())
        log.info("=" * 72)


async def main():
    worker = Worker()
    try:
        await worker.run()
    except KeyboardInterrupt:
        log.warning("Interrupted by user. Saving checkpoint...")
        async with worker.save_lock:
            await worker.save_results()
    except Exception:
        log.exception("Fatal error")
        sys.exit(1)


if __name__ == "__main__":
    asyncio.run(main())