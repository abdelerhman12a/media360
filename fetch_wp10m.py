#!/usr/bin/env python3
"""Fetch Tier-A (real title+date+link) entries from public WordPress REST APIs.

Resumable: staging_wp10m.db tables entries/done/hosts(checkpoint).
Polite: sequential paging per host, >=0.55s between request starts per host
(~1.8 req/s), stop a host on 403/429. No keys, no signups, stdlib only.
Dedup: SHA1 of lowercased stripped URL (entries.hash PRIMARY KEY).
"""
import argparse, base64, gzip, hashlib, html, http.client, json, os, re, sqlite3, ssl, sys, threading, time
import urllib.error, urllib.parse, urllib.request
from concurrent.futures import ThreadPoolExecutor, as_completed
from datetime import datetime, timezone
from pathlib import Path

BASE = Path(__file__).resolve().parent
DB = BASE / "staging_wp10m.db"
UA = "Media360CorpusResearch/1.0 (public WP REST metadata; polite pacing)"
PACE = 0.55
EG, GL, GEN = "egypt_finance_media", "global_finance_media", "general"

# (base_url, source_name, relevance) -- candidates probed once each
C = []
def add(rel, pairs):
    for url, name in pairs:
        C.append((url.rstrip("/"), name, rel))

add(EG, [
 ("https://amwalalghad.com","Amwal Al Ghad"),("https://www.almasryalyoum.com","Al-Masry Al-Youm"),
 ("https://www.youm7.com","Youm7"),("https://www.elbalad.news","ElBalad"),
 ("https://www.cairo24.com","Cairo24"),("https://www.masrawy.com","Masrawy"),
 ("https://www.vetogate.com","Veto Gate"),("https://www.dostor.org","Al-Dostor"),
 ("https://www.elfagr.org","El-Fagr"),("https://www.shorouknews.com","Shorouk News"),
 ("https://gate.ahram.org.eg","Ahram Gate"),("https://www.ahram.org.eg","Ahram"),
 ("https://akhbarelyom.com","Akhbar El-Yom"),("https://www.elwatannews.com","El-Watan News"),
 ("https://www.albawabhnews.com","Al-Bawaba News Egypt"),("https://www.rosaelyoussef.com","Rosa El-Youssef"),
 ("https://www.albawaba.com","Al Bawaba"),("https://www.elgornal.net","El Gornal"),
 ("https://www.egyptindependent.com","Egypt Independent"),("https://www.dailynewsegypt.com","Daily News Egypt"),
 ("https://egypttoday.com","Egypt Today"),("https://www.madamasr.com","Mada Masr"),
 ("https://enterprise.press","Enterprise Egypt"),("https://invest-gate.me","Invest-Gate"),
 ("https://egyptianstreets.com","Egyptian Streets"),("https://www.businesstodayegypt.com","Business Today Egypt"),
 ("https://cairoscene.com","CairoScene"),("https://www.zawya.com","Zawya"),
 ("https://www.egypt-business.com","Egypt Business"),("https://www.almalnews.com","Al Mal News"),
 ("https://alborsaanews.com","Al Borsa News"),("https://www.hapi-journal.com","Hapi Journal"),
 ("https://www.capitalistegypt.com","Capitalist Egypt"),("https://www.el3اصمة.com","El3asema"),
 ("https://www.masralarabia.com","Masr Al-Arabia"),("https://www.elfagr.com","El-Fagr com"),
 ("https://www.elbalad.com","ElBalad com"),("https://www.soutalomma.com","Sout Al-Omma"),
 ("https://www.almasdar.com","Al-Masdar"),("https://www.egyptian-gazette.com","Egyptian Gazette"),
 ("https://english.ahram.org.eg","Ahram Online"),("https://www.ahramonline.org","Ahram Online org"),
 # Arabic / MENA
 ("https://arabi21.com","Arabi21"),("https://www.alquds.co.uk","Al-Quds Al-Arabi"),
 ("https://www.alaraby.co.uk","Al-Araby Al-Jadeed"),("https://www.skynewsarabia.com","Sky News Arabia"),
 ("https://www.alarabiya.net","Al Arabiya"),("https://www.cnbcarabia.com","CNBC Arabia"),
 ("https://www.aleqt.com","Al-Eqtisadiah"),("https://aawsat.com","Asharq Al-Awsat"),
 ("https://www.independentarabia.com","Independent Arabia"),("https://www.aljazeera.net","Al Jazeera Arabic"),
 ("https://www.bbc.com/arabic","BBC Arabic"),("https://arabic.rt.com","RT Arabic"),
 ("https://sputnikarabic.ae","Sputnik Arabic"),("https://arabic.euronews.com","Euronews Arabic"),
 ("https://www.dw.com/ar","DW Arabic"),("https://www.france24.com/ar","France24 Arabic"),
 ("https://www.annahar.com","An-Nahar"),("https://www.aljoumhouria.com","Al Joumhouria"),
 ("https://addiyar.com","Ad-Diyar"),("https://al-akhbar.com","Al-Akhbar Lebanon"),
 ("https://www.almodon.com","Al-Modon"),("https://www.almayadeen.net","Al Mayadeen"),
 ("https://www.alarab.co.uk","Al-Arab London"),("https://www.alwatan.com.sa","Al-Watan Saudi"),
 ("https://www.okaz.com.sa","Okaz"),("https://sabq.org","Sabq"),("https://ajel.sa","Ajel"),
 ("https://www.alriyadh.com","Al-Riyadh"),("https://www.al-madina.com","Al-Madina"),
 ("https://www.alyaum.com","Al-Yaum"),("https://www.emaratalyoum.com","Emarat Al Youm"),
 ("https://www.albayan.ae","Al Bayan"),("https://www.alkhaleej.ae","Al Khaleej"),
 ("https://www.alittihad.ae","Al-Ittihad UAE"),("https://www.thenationalnews.com","The National"),
 ("https://gulfnews.com","Gulf News"),("https://www.khaleejtimes.com","Khaleej Times"),
 ("https://www.arabnews.com","Arab News"),("https://saudigazette.com.sa","Saudi Gazette"),
 ("https://www.qatar-tribune.com","Qatar Tribune"),("https://thepeninsulaqatar.com","The Peninsula Qatar"),
 ("https://www.gulf-times.com","Gulf Times"),("https://timesofoman.com","Times of Oman"),
 ("https://muscatdaily.com","Muscat Daily"),("https://jordantimes.com","Jordan Times"),
 ("https://www.ammonnews.net","Ammon News"),("https://www.khaberni.com","Khaberni"),
 ("https://www.sarayanews.com","Saraya News"),("https://www.royanews.tv","Roya News"),
 ("https://alghad.com","Al-Ghad Jordan"),("https://www.addustour.com","Ad-Dustour Jordan"),
 ("https://www.maannews.net","Maan News"),("https://www.alquds.com","Al-Quds Palestine"),
 ("https://english.wafa.ps","Wafa English"),("https://www.wafa.ps","Wafa"),
 ("https://www.asharq.com","Asharq Business"),("https://www.asharqbusiness.com","Asharq Business com"),
 ("https://www.alhurra.com","Alhurra"),("https://www.eremnews.com","Erem News"),
 ("https://www.noonpost.com","Noon Post"),("https://www.alaraby.com","Al-Araby com"),
 ("https://www.elaph.com","Elaph"),("https://www.alanba.com.kw","Al-Anba Kuwait"),
 ("https://www.alqabas.com","Al-Qabas"),("https://www.alraimedia.com","Al-Rai Kuwait"),
 ("https://www.aljarida.com","Al-Jarida Kuwait"),("https://www.akhbar-alkhaleej.com","Akhbar Al Khaleej"),
 ("https://www.alayam.com","Al-Ayam Bahrain"),("https://www.alwasatnews.com","Al-Wasat Bahrain"),
 ("https://www.shabiba.com","Al-Shabiba Oman"),("https://www.omandaily.om","Oman Daily"),
 ("https://www.alarab.qa","Al-Arab Qatar"),("https://www.al-watan.com","Al-Watan Qatar"),
 ("https://www.alsharq.com","Al-Sharq Qatar"),("https://www.raya.com","Al-Raya Qatar"),
 ("https://www.akhbarlibya24.net","Akhbar Libya 24"),("https://libyaobserver.ly","Libya Observer"),
 ("https://www.libyaherald.com","Libya Herald"),("https://www.echoroukonline.com","Echorouk Algeria"),
 ("https://www.elkhabar.com","El Khabar Algeria"),("https://www.ennaharonline.com","Ennahar Algeria"),
 ("https://www.hespress.com","Hespress Morocco"),("https://www.le360.ma","Le360 Morocco"),
 ("https://www.moroccoworldnews.com","Morocco World News"),("https://www.tunisienumerique.com","Tunisie Numerique"),
 ("https://www.businessnews.com.tn","Business News Tunisia"),("https://www.webmanagercenter.com","Webmanagercenter Tunisia"),
 ("https://www.sudanakhbar.com","Sudan Akhbar"),("https://www.altaghyeer.info","Al-Taghyeer Sudan"),
 ("https://www.alsumaria.tv","Alsumaria Iraq"),("https://www.shafaq.com","Shafaq News Iraq"),
 ("https://www.iraqinews.com","Iraqi News"),("https://www.rudaw.net","Rudaw"),
 ("https://www.enabbaladi.net","Enab Baladi Syria"),("https://www.syriahr.com","SOHR"),
 ("https://www.alsouria.net","Al-Souria"),("https://www.almasdarnews.com","Al-Masdar News"),
 ("https://www.middleeastmonitor.com","Middle East Monitor"),("https://www.middleeasteye.net","Middle East Eye"),
 ("https://www.newarab.com","The New Arab"),("https://www.al-monitor.com","Al-Monitor"),
 ("https://www.dailysabah.com","Daily Sabah"),("https://www.hurriyetdailynews.com","Hurriyet Daily News"),
 ("https://www.jpost.com","Jerusalem Post"),("https://www.timesofisrael.com","Times of Israel"),
 ("https://www.haaretz.com","Haaretz"),
])
add(GL, [
 ("https://techcrunch.com","TechCrunch"),("https://www.theverge.com","The Verge"),
 ("https://www.wired.com","Wired"),("https://arstechnica.com","Ars Technica"),
 ("https://fortune.com","Fortune"),("https://www.forbes.com","Forbes"),
 ("https://www.marketwatch.com","MarketWatch"),("https://www.barrons.com","Barron's"),
 ("https://www.wsj.com","WSJ"),("https://www.ft.com","Financial Times"),
 ("https://www.economist.com","The Economist"),("https://www.bloomberg.com","Bloomberg"),
 ("https://www.reuters.com","Reuters"),("https://apnews.com","AP News"),
 ("https://www.cnn.com","CNN"),("https://www.bbc.com","BBC"),
 ("https://www.theguardian.com","The Guardian"),("https://www.nytimes.com","NYTimes"),
 ("https://www.washingtonpost.com","Washington Post"),("https://www.aljazeera.com","Al Jazeera English"),
 ("https://www.vox.com","Vox"),("https://www.axios.com","Axios"),
 ("https://www.businessinsider.com","Business Insider"),("https://www.cnbc.com","CNBC"),
 ("https://www.huffpost.com","HuffPost"),("https://time.com","Time"),
 ("https://www.theatlantic.com","The Atlantic"),("https://www.newyorker.com","New Yorker"),
 ("https://slate.com","Slate"),("https://www.salon.com","Salon"),
 ("https://thehill.com","The Hill"),("https://www.politico.com","Politico"),
 ("https://www.propublica.org","ProPublica"),("https://theintercept.com","The Intercept"),
 ("https://qz.com","Quartz"),("https://www.fastcompany.com","Fast Company"),
 ("https://www.inc.com","Inc."),("https://www.entrepreneur.com","Entrepreneur"),
 ("https://venturebeat.com","VentureBeat"),("https://www.zdnet.com","ZDNet"),
 ("https://www.cnet.com","CNET"),("https://www.digitaltrends.com","Digital Trends"),
 ("https://www.androidauthority.com","Android Authority"),("https://9to5mac.com","9to5Mac"),
 ("https://9to5google.com","9to5Google"),("https://www.macrumors.com","MacRumors"),
 ("https://appleinsider.com","AppleInsider"),("https://www.bleepingcomputer.com","BleepingComputer"),
 ("https://www.theregister.com","The Register"),("https://www.techradar.com","TechRadar"),
 ("https://www.pcworld.com","PCWorld"),("https://www.computerworld.com","Computerworld"),
 ("https://www.infoworld.com","InfoWorld"),("https://www.cio.com","CIO"),
 ("https://www.coindesk.com","CoinDesk"),("https://cointelegraph.com","Cointelegraph"),
 ("https://decrypt.co","Decrypt"),("https://www.theblock.co","The Block"),
 ("https://blockworks.co","Blockworks"),("https://www.benzinga.com","Benzinga"),
 ("https://seekingalpha.com","Seeking Alpha"),("https://www.investing.com","Investing.com"),
 ("https://www.fool.com","Motley Fool"),("https://www.thestreet.com","TheStreet"),
 ("https://www.kiplinger.com","Kiplinger"),("https://www.morningstar.com","Morningstar"),
 ("https://www.zacks.com","Zacks"),("https://www.marketbeat.com","MarketBeat"),
 ("https://www.wsj.com/market-data","WSJ Market Data"),("https://www.investopedia.com","Investopedia"),
 ("https://www.nasdaq.com","Nasdaq"),("https://www.bloombergquint.com","BloombergQuint"),
 ("https://www.livemint.com","Mint"),("https://economictimes.indiatimes.com","Economic Times India"),
 ("https://www.business-standard.com","Business Standard"),("https://www.moneycontrol.com","Moneycontrol"),
 ("https://www.thehindu.com","The Hindu"),("https://www.hindustantimes.com","Hindustan Times"),
 ("https://www.ndtv.com","NDTV"),("https://www.indiatoday.in","India Today"),
 ("https://www.firstpost.com","Firstpost"),("https://www.news18.com","News18"),
 ("https://www.dawn.com","Dawn Pakistan"),("https://tribune.com.pk","Express Tribune"),
 ("https://www.geo.tv","Geo TV"),("https://arynews.tv","ARY News"),
 ("https://www.brecorder.com","Business Recorder"),("https://profit.pakistantoday.com.pk","Profit Pakistan"),
 ("https://www.thedailystar.net","Daily Star Bangladesh"),("https://www.dhakatribune.com","Dhaka Tribune"),
 ("https://www.straitstimes.com","Straits Times"),("https://www.channelnewsasia.com","CNA"),
 ("https://www.businesstimes.com.sg","Business Times Singapore"),("https://www.scmp.com","SCMP"),
 ("https://www.japantimes.co.jp","Japan Times"),("https://www.koreatimes.co.kr","Korea Times"),
 ("https://www.koreaherald.com","Korea Herald"),("https://www.taipeitimes.com","Taipei Times"),
 ("https://www.bangkokpost.com","Bangkok Post"),("https://www.nationthailand.com","Nation Thailand"),
 ("https://www.thejakartapost.com","Jakarta Post"),("https://www.thestar.com.my","The Star Malaysia"),
 ("https://www.nst.com.my","NST Malaysia"),("https://www.inquirer.net","Inquirer Philippines"),
 ("https://www.philstar.com","Philstar"),("https://www.rappler.com","Rappler"),
 ("https://www.abc.net.au","ABC Australia"),("https://www.smh.com.au","Sydney Morning Herald"),
 ("https://www.theage.com.au","The Age"),("https://www.afr.com","Australian Financial Review"),
 ("https://www.nzherald.co.nz","NZ Herald"),("https://www.stuff.co.nz","Stuff NZ"),
 ("https://www.theglobeandmail.com","Globe and Mail"),("https://nationalpost.com","National Post"),
 ("https://www.cbc.ca","CBC"),("https://globalnews.ca","Global News Canada"),
 ("https://www.ctvnews.ca","CTV News"),("https://www.irishtimes.com","Irish Times"),
 ("https://www.independent.ie","Irish Independent"),("https://www.telegraph.co.uk","Telegraph"),
 ("https://www.independent.co.uk","Independent UK"),("https://www.standard.co.uk","Evening Standard"),
 ("https://www.mirror.co.uk","Mirror"),("https://www.express.co.uk","Express UK"),
 ("https://www.dailymail.co.uk","Daily Mail"),("https://www.thesun.co.uk","The Sun"),
 ("https://inews.co.uk","i News"),("https://www.cityam.com","City A.M."),
 ("https://www.thisismoney.co.uk","This is Money"),("https://www.fool.co.uk","Motley Fool UK"),
 ("https://www.lse.co.uk","LSE.co.uk"),("https://www.proactiveinvestors.co.uk","Proactive Investors"),
 ("https://www.sharecast.com","Sharecast"),("https://www.lemondefr.com","Le Monde English"),
 ("https://www.lemonde.fr","Le Monde"),("https://www.lefigaro.fr","Le Figaro"),
 ("https://www.lesechos.fr","Les Echos"),("https://www.dw.com/en","DW English"),
 ("https://www.france24.com/en","France24 English"),("https://www.euronews.com","Euronews"),
 ("https://www.politico.eu","Politico Europe"),("https://euobserver.com","EUobserver"),
 ("https://www.euractiv.com","Euractiv"),("https://www.thelocal.com","The Local"),
 ("https://www.rt.com","RT English"),("https://sputnikglobe.com","Sputnik Globe"),
 ("https://tass.com","TASS"),("https://www.interfax.com","Interfax"),
 ("https://www.kyivpost.com","Kyiv Post"),("https://kyivindependent.com","Kyiv Independent"),
 ("https://www.pravda.com.ua/eng","Ukrainska Pravda English"),("https://www.themoscowtimes.com","Moscow Times"),
 ("https://meduza.io/en","Meduza English"),("https://www.bellingcat.com","Bellingcat"),
 ("https://www.news24.com","News24 South Africa"),("https://www.timeslive.co.za","TimesLIVE"),
 ("https://mg.co.za","Mail & Guardian"),("https://www.businesslive.co.za","BusinessLIVE"),
 ("https://www.dailymaverick.co.za","Daily Maverick"),("https://www.premiumtimesng.com","Premium Times Nigeria"),
 ("https://punchng.com","Punch Nigeria"),("https://www.vanguardngr.com","Vanguard Nigeria"),
 ("https://www.thisdaylive.com","ThisDay Nigeria"),("https://businessday.ng","BusinessDay Nigeria"),
 ("https://www.nation.africa","Nation Africa"),("https://www.standardmedia.co.ke","Standard Kenya"),
 ("https://www.theeastafrican.co.ke","East African"),("https://www.monitor.co.ug","Monitor Uganda"),
 ("https://www.graphic.com.gh","Graphic Ghana"),("https://www.myjoyonline.com","MyJoyOnline Ghana"),
 ("https://www.citinewsroom.com","Citi Newsroom Ghana"),("https://www.ghanaweb.com","GhanaWeb"),
 ("https://www.buenosairesherald.com","Buenos Aires Herald"),("https://www.batimes.com.ar","Buenos Aires Times"),
 ("https://www.riotimesonline.com","Rio Times"),("https://mexiconewsdaily.com","Mexico News Daily"),
 ("https://www.eluniversal.com.mx","El Universal Mexico"),("https://www.jornada.com.mx","La Jornada"),
 ("https://www.emol.com","Emol Chile"),("https://www.latercera.com","La Tercera"),
 ("https://www.eltiempo.com","El Tiempo Colombia"),("https://www.elespectador.com","El Espectador"),
 ("https://www.elcomercio.pe","El Comercio Peru"),("https://www.elpais.com","El Pais"),
 ("https://www.elmundo.es","El Mundo"),("https://www.abc.es","ABC Spain"),
 ("https://www.lavanguardia.com","La Vanguardia"),("https://www.expansion.com","Expansion Spain"),
 ("https://www.corriere.it","Corriere della Sera"),("https://www.repubblica.it","La Repubblica"),
 ("https://www.ilsole24ore.com","Il Sole 24 Ore"),("https://www.ansa.it","ANSA"),
 ("https://www.spiegel.de","Spiegel"),("https://www.faz.net","FAZ"),
 ("https://www.handelsblatt.com","Handelsblatt"),("https://www.welt.de","Welt"),
 ("https://www.bild.de","Bild"),("https://www.nzz.ch","NZZ"),
 ("https://www.tagesanzeiger.ch","Tages-Anzeiger"),("https://www.derstandard.at","Der Standard"),
 ("https://www.diepresse.com","Die Presse"),("https://www.volkskrant.nl","Volkskrant"),
 ("https://www.nrc.nl","NRC"),("https://www.telegraaf.nl","Telegraaf"),
 ("https://www.hln.be","HLN Belgium"),("https://www.demorgen.be","De Morgen"),
 ("https://www.svd.se","Svenska Dagbladet"),("https://www.dn.se","Dagens Nyheter"),
 ("https://www.aftonbladet.se","Aftonbladet"),("https://www.expressen.se","Expressen"),
 ("https://www.aftenposten.no","Aftenposten"),("https://www.vg.no","VG Norway"),
 ("https://www.dr.dk","DR Denmark"),("https://politiken.dk","Politiken"),
 ("https://www.hs.fi","Helsingin Sanomat"),("https://yle.fi","Yle"),
 ("https://www.postimees.ee","Postimees"),("https://www.delfi.lt","Delfi Lithuania"),
 ("https://www.lsm.lv","LSM Latvia"),("https://www.gazeta.pl","Gazeta Poland"),
 ("https://www.rp.pl","Rzeczpospolita"),("https://www.wyborcza.pl","Wyborcza"),
 ("https://www.idnes.cz","iDNES Czech"),("https://www.novinky.cz","Novinky"),
 ("https://www.sme.sk","SME Slovakia"),("https://index.hu","Index Hungary"),
 ("https://www.origo.hu","Origo Hungary"),("https://www.hotnews.ro","HotNews Romania"),
 ("https://www.digi24.ro","Digi24 Romania"),("https://www.24chasa.bg","24 Chasa Bulgaria"),
 ("https://www.dnevnik.bg","Dnevnik Bulgaria"),("https://www.kathimerini.gr","Kathimerini"),
 ("https://www.tovima.gr","To Vima"),("https://www.ekathimerini.com","Ekathimerini English"),
 ("https://www.jutarnji.hr","Jutarnji Croatia"),("https://www.vecernji.hr","Vecernji Croatia"),
 ("https://www.delo.si","Delo Slovenia"),("https://www.politika.rs","Politika Serbia"),
 ("https://www.blic.rs","Blic Serbia"),("https://www.vijesti.me","Vijesti Montenegro"),
 ("https://www.kohajone.com","Koha Jone Albania"),("https://www.reporter.al","Reporter Albania"),
])
add(GEN, [
 ("https://www.buzzfeed.com","BuzzFeed"),("https://mashable.com","Mashable"),
 ("https://www.engadget.com","Engadget"),("https://gizmodo.com","Gizmodo"),
 ("https://variety.com","Variety"),("https://deadline.com","Deadline"),
 ("https://www.hollywoodreporter.com","Hollywood Reporter"),("https://www.rollingstone.com","Rolling Stone"),
 ("https://pitchfork.com","Pitchfork"),("https://www.theverge.com/tech","The Verge Tech"),
 ("https://www.gamespot.com","GameSpot"),("https://www.ign.com","IGN"),
 ("https://www.polygon.com","Polygon"),("https://kotaku.com","Kotaku"),
 ("https://www.eurogamer.net","Eurogamer"),("https://www.pcgamer.com","PC Gamer"),
 ("https://www.rockpapershotgun.com","Rock Paper Shotgun"),("https://www.tomshardware.com","Tom's Hardware"),
 ("https://www.tomsguide.com","Tom's Guide"),("https://www.anandtech.com","AnandTech"),
 ("https://www.xda-developers.com","XDA Developers"),("https://www.gsmarena.com","GSMArena"),
 ("https://www.phonearena.com","PhoneArena"),("https://www.androidpolice.com","Android Police"),
 ("https://www.androidcentral.com","Android Central"),("https://www.imore.com","iMore"),
 ("https://www.windowscentral.com","Windows Central"),("https://www.howtogeek.com","How-To Geek"),
 ("https://lifehacker.com","Lifehacker"),("https://www.makeuseof.com","MakeUseOf"),
 ("https://www.sciencealert.com","ScienceAlert"),("https://www.livescience.com","Live Science"),
 ("https://www.space.com","Space.com"),("https://www.nature.com","Nature"),
 ("https://www.science.org","Science"),("https://www.newscientist.com","New Scientist"),
 ("https://www.scientificamerican.com","Scientific American"),("https://phys.org","Phys.org"),
 ("https://www.eurekalert.org","EurekAlert"),("https://medicalxpress.com","Medical Xpress"),
 ("https://techxplore.com","Tech Xplore"),("https://www.statnews.com","STAT News"),
 ("https://www.fiercepharma.com","Fierce Pharma"),("https://www.fiercebiotech.com","Fierce Biotech"),
 ("https://www.healthline.com","Healthline"),("https://www.medicalnewstoday.com","Medical News Today"),
 ("https://www.webmd.com","WebMD"),("https://www.verywellhealth.com","Verywell Health"),
])

add(EG, [
 ("https://www.akhbarak.net","Akhbarak Egypt"),("https://www.algomhuriaonline.com","Al Gomhuria"),
 ("https://www.almessa.net.eg","Al Messaa"),("https://www.egyptianmail.com","Egyptian Mail"),
 ("https://www.egynews.net","EgyNews Maspero"),("https://www.sis.gov.eg","Egypt SIS"),
 ("https://www.presidency.eg","Egypt Presidency"),("https://www.cabinet.gov.eg","Egypt Cabinet"),
 ("https://www.mof.gov.eg","Egypt Ministry of Finance"),("https://www.cbe.org.eg","Central Bank of Egypt"),
 ("https://www.egx.com.eg","Egyptian Exchange"),("https://www.mped.gov.eg","Egypt Planning Ministry"),
 ("https://www.eta.gov.eg","Egypt Tax Authority"),("https://www.gafi.gov.eg","GAFI Egypt"),
 ("https://www.idsc.gov.eg","IDSC Egypt"),("https://www.capmas.gov.eg","CAPMAS Egypt"),
 ("https://www.fra.gov.eg","FRA Egypt"),("https://www.alkahera24.com","Al Qahera 24"),
 ("https://www.extranews.tv","Extra News Egypt"),("https://www.sada-elbalad.com","Sada El Balad"),
 ("https://www.elosboa.com","Al Osboa"),("https://www.ahlmisrnews.com","Ahl Misr News"),
 ("https://www.elmasdar.com","El Masdar Egypt"),("https://www.misr5.com","Misr5"),
 ("https://www.nmisr.com","N Misr"),("https://www.yallakora.com","Yalla Kora"),
 ("https://www.filgoal.com","FilGoal"),("https://www.kingfut.com","KingFut"),
 ("https://www.mubasher.info","Mubasher"),("https://www.argaam.com","Argaam"),
 ("https://www.maaal.com","Maaal"),("https://www.wamda.com","Wamda"),
 ("https://www.menabytes.com","MENAbytes"),("https://www.almrsal.com","Almrsal"),
 ("https://mawdoo3.com","Mawdoo3"),("https://www.sasapost.com","Sasa Post"),
 ("https://www.ida2at.com","Ida2at"),("https://www.arageek.com","AraGeek"),
 ("https://www.aitnews.com","AIT News Arabic Tech"),("https://arabic.news.cn","Xinhua Arabic"),
 ("https://www.aa.com.tr/ar","Anadolu Arabic"),("https://www.trtarabi.com","TRT Arabi"),
 ("https://www.thaqfya.com","Thaqfya"),("https://www.arabhardware.net","Arab Hardware"),
 ("https://www.tech-wd.com","Tech World Arabic"),("https://www.hsoub.com","Hsoub"),
 ("https://www.alnaharegypt.com","Al Nahar Egypt"),("https://www.cbc-eg.com","CBC Egypt"),
 ("https://www.dmc-eg.com","DMC Egypt"),("https://www.ontv-eg.com","ON TV Egypt"),
])
add(GL, [
 ("https://www.fool.ca","Motley Fool Canada"),("https://www.fool.com.au","Motley Fool Australia"),
 ("https://www.investors.com","Investor's Business Daily"),("https://stockanalysis.com","Stock Analysis"),
 ("https://companiesmarketcap.com","CompaniesMarketCap"),("https://www.macrotrends.net","Macrotrends"),
 ("https://www.africanews.com","Africanews"),("https://www.voanews.com","VOA News"),
 ("https://www.rferl.org","Radio Free Europe"),("https://www.occrp.org","OCCRP"),
 ("https://www.icij.org","ICIJ"),("https://www.chicagotribune.com","Chicago Tribune"),
 ("https://www.latimes.com","LA Times"),("https://www.nydailynews.com","NY Daily News"),
 ("https://www.baltimoresun.com","Baltimore Sun"),("https://www.orlandosentinel.com","Orlando Sentinel"),
 ("https://www.sun-sentinel.com","Sun Sentinel"),("https://www.courant.com","Hartford Courant"),
 ("https://www.mcall.com","Morning Call"),("https://www.dailypress.com","Daily Press"),
 ("https://www.pilotonline.com","Virginian-Pilot"),("https://www.usatoday.com","USA Today"),
 ("https://www.azcentral.com","AZ Central"),("https://www.jsonline.com","Milwaukee Journal Sentinel"),
 ("https://www.indystar.com","Indianapolis Star"),("https://www.cincinnati.com","Cincinnati Enquirer"),
 ("https://www.tennessean.com","Tennessean"),("https://www.miamiherald.com","Miami Herald"),
 ("https://www.kansascity.com","Kansas City Star"),("https://www.sacbee.com","Sacramento Bee"),
 ("https://www.charlotteobserver.com","Charlotte Observer"),("https://www.newsobserver.com","News & Observer"),
 ("https://www.star-telegram.com","Star-Telegram"),("https://www.chron.com","Houston Chronicle"),
 ("https://www.sfgate.com","SFGate"),("https://www.seattlepi.com","Seattle PI"),
 ("https://www.mysanantonio.com","MySA"),("https://www.timesunion.com","Times Union"),
 ("https://www.nj.com","NJ.com"),("https://www.al.com","AL.com"),
 ("https://www.cleveland.com","Cleveland.com"),("https://www.oregonlive.com","OregonLive"),
 ("https://www.mlive.com","MLive"),("https://www.masslive.com","MassLive"),
 ("https://www.pennlive.com","PennLive"),("https://www.syracuse.com","Syracuse.com"),
 ("https://www.birminghammail.co.uk","Birmingham Mail"),("https://www.manchestereveningnews.co.uk","Manchester Evening News"),
 ("https://www.liverpoolecho.co.uk","Liverpool Echo"),("https://www.chroniclelive.co.uk","ChronicleLive"),
 ("https://www.walesonline.co.uk","WalesOnline"),("https://www.dailyrecord.co.uk","Daily Record"),
 ("https://www.belfastlive.co.uk","BelfastLive"),("https://www.irishmirror.ie","Irish Mirror"),
 ("https://www.expressandstar.com","Express & Star"),("https://www.yorkshirepost.co.uk","Yorkshire Post"),
 ("https://www.scotsman.com","The Scotsman"),("https://www.heraldscotland.com","Herald Scotland"),
 ("https://www.belfasttelegraph.co.uk","Belfast Telegraph"),("https://www.irishnews.com","Irish News"),
 ("https://www.trtworld.com","TRT World"),("https://www.aa.com.tr/en","Anadolu English"),
 ("https://www.yenisafak.com","Yeni Safak"),("https://www.sabah.com.tr","Sabah"),
 ("https://www.milliyet.com.tr","Milliyet"),("https://www.hurriyet.com.tr","Hurriyet"),
 ("https://www.sozcu.com.tr","Sozcu"),("https://www.cumhuriyet.com.tr","Cumhuriyet"),
])

# de-dup candidates by base url, keep first
_seen=set(); CANDIDATES=[]
for u,n,r in C:
    if u not in _seen:
        _seen.add(u); CANDIDATES.append((u,n,r))

TAG = re.compile(r"<[^>]+>"); WS = re.compile(r"\s+")
def clean(s):
    if not isinstance(s,str): return ""
    if "<" in s: s = TAG.sub(" ", s)
    if "&" in s: s = html.unescape(s)
    return WS.sub(" ", s).strip()

def now():
    return datetime.now(timezone.utc).isoformat(timespec="seconds")

def init_db():
    con = sqlite3.connect(DB, check_same_thread=False, timeout=60)
    con.execute("PRAGMA journal_mode=WAL"); con.execute("PRAGMA synchronous=NORMAL")
    con.execute("PRAGMA cache_size=-262144"); con.execute("PRAGMA temp_store=MEMORY")
    con.execute("PRAGMA mmap_size=1073741824")
    con.execute("""CREATE TABLE IF NOT EXISTS entries(
        hash TEXT PRIMARY KEY, source_name TEXT, source_type TEXT, title TEXT,
        link TEXT, published TEXT, fetched_at TEXT, tier TEXT, relevance TEXT, snippet TEXT)""")
    con.execute("CREATE TABLE IF NOT EXISTS done(url TEXT PRIMARY KEY, n INTEGER, status TEXT)")
    con.execute("""CREATE TABLE IF NOT EXISTS hosts(
        base_url TEXT PRIMARY KEY, source_name TEXT, relevance TEXT,
        total INTEGER, total_pages INTEGER, next_page INTEGER DEFAULT 1,
        status TEXT, bytes INTEGER DEFAULT 0, fetched INTEGER DEFAULT 0,
        inserted INTEGER DEFAULT 0, last_error TEXT, updated_at TEXT)""")
    con.execute("CREATE INDEX IF NOT EXISTS idx_entries_source ON entries(source_name)")
    con.commit(); return con

def fetch_url(url, timeout=25):
    """Return (status, headers dict lower, body bytes, nbytes_downloaded)."""
    req = urllib.request.Request(url, headers={
        "User-Agent": UA, "Accept": "application/json",
        "Accept-Encoding": "gzip"})
    try:
        with urllib.request.urlopen(req, timeout=timeout) as resp:
            raw = resp.read(); status = resp.status
            hdrs = {k.lower(): v for k, v in resp.headers.items()}
    except urllib.error.HTTPError as e:
        raw = e.read() if e.fp else b""; status = e.code
        hdrs = {k.lower(): v for k, v in (e.headers.items() if e.headers else [])}
    nbytes = len(raw)
    if hdrs.get("content-encoding","").lower() == "gzip" and raw:
        try: raw = gzip.decompress(raw)
        except Exception: pass
    return status, hdrs, raw, nbytes

class HostConn:
    """Persistent keep-alive HTTPS connection for one host (via env proxy
    tunnel if set). urllib re-does proxy CONNECT+TLS per page; this reuses."""
    def __init__(self):
        self.conn = None; self.host = None
        self.map_from = None; self.map_to = None
        self.proxy = urllib.parse.urlparse(
            os.environ.get("https_proxy") or os.environ.get("HTTPS_PROXY") or "")
    def _connect(self, host):
        self.close()
        ctx = ssl.create_default_context()
        if self.proxy.hostname:
            c = http.client.HTTPSConnection(self.proxy.hostname, self.proxy.port or 3128,
                                            timeout=30, context=ctx)
            headers = {}
            if self.proxy.username:
                cred = f"{urllib.parse.unquote(self.proxy.username)}:{urllib.parse.unquote(self.proxy.password or '')}"
                headers["Proxy-Authorization"] = "Basic " + base64.b64encode(cred.encode()).decode()
            c.set_tunnel(host, 443, headers=headers)
        else:
            c = http.client.HTTPSConnection(host, 443, timeout=30, context=ctx)
        self.conn = c; self.host = host
    def close(self):
        if self.conn:
            try: self.conn.close()
            except Exception: pass
        self.conn = None; self.host = None
    def get(self, url, _redirects=0):
        if self.map_to and url.startswith(self.map_from):
            url = self.map_to + url[len(self.map_from):]
        u = urllib.parse.urlparse(url)
        path = u.path + ("?" + u.query if u.query else "")
        last_exc = None
        for attempt in (1, 2):
            try:
                if self.conn is None or self.host != u.hostname:
                    self._connect(u.hostname)
                self.conn.request("GET", path, headers={
                    "User-Agent": UA, "Accept": "application/json",
                    "Accept-Encoding": "gzip", "Connection": "keep-alive",
                    "Host": u.hostname})
                resp = self.conn.getresponse()
                raw = resp.read(); status = resp.status
                hdrs = {k.lower(): v for k, v in resp.getheaders()}
                if resp.will_close:
                    self.close()
                break
            except Exception as e:
                last_exc = e; self.close()
                if attempt == 2:
                    raise
        if status in (301,302,303,307,308) and hdrs.get("location") and _redirects < 3:
            loc = urllib.parse.urljoin(url, hdrs["location"])
            if "/wp-json/" in loc and "/wp-json/" in url:
                self.map_from = url.split("/wp-json/")[0]
                self.map_to = loc.split("/wp-json/")[0]
            self.close()
            return self.get(loc, _redirects+1)
        nb = len(raw)
        if hdrs.get("content-encoding","").lower() == "gzip" and raw:
            try: raw = gzip.decompress(raw)
            except Exception: pass
        return status, hdrs, raw, nb

def posts_url(base, page, per_page=100):
    q = urllib.parse.urlencode({
        "per_page": per_page, "page": page, "orderby": "date", "order": "asc",
        "after": "2000-01-01T00:00:00",
        "_fields": "date,title,link,excerpt,categories"})
    return f"{base}/wp-json/wp/v2/posts?{q}"

def probe_one(con, lock, cand):
    base, name, rel = cand
    with lock:
        row = con.execute("SELECT status,total FROM hosts WHERE base_url=?", (base,)).fetchone()
    if row:  # probe each candidate once; resumable runs skip known hosts
        return (base, name, row[1], row[0], 0)
    url = posts_url(base, 1, per_page=1)
    try:
        status, hdrs, raw, nb = fetch_url(url, timeout=15)
    except Exception as e:
        st, total, tp, err = "probe_error", None, None, f"{type(e).__name__}: {e}"[:200]
        with lock:
            con.execute("""INSERT INTO hosts(base_url,source_name,relevance,total,total_pages,next_page,status,bytes,last_error,updated_at)
                VALUES(?,?,?,?,?,1,?,?,?,?) ON CONFLICT(base_url) DO UPDATE SET
                status=excluded.status,last_error=excluded.last_error,updated_at=excluded.updated_at,
                bytes=hosts.bytes+excluded.bytes""",
                (base,name,rel,total,tp,st,0,err,now())); con.commit()
        return (base, name, None, st, 0)
    total = tp = None; st = f"http_{status}"; err = ""
    if status == 200:
        try:
            data = json.loads(raw.decode("utf-8","replace"))
            if isinstance(data, list):
                total = int(hdrs.get("x-wp-total") or len(data))
                tp = int(hdrs.get("x-wp-totalpages") or 0) or None
                st = "ok" if total > 0 else "ok_empty"
                if data:
                    d0 = data[0]
                    if not (isinstance(d0,dict) and d0.get("link") and clean((d0.get("title") or {}).get("rendered",""))):
                        st = "ok_no_title_link"
            else:
                st = "not_wp_list"
        except Exception as e:
            st = "not_wp_json"; err = str(e)[:200]
    elif status in (403,429):
        st = f"stopped_{status}"
    with lock:
        con.execute("""INSERT INTO hosts(base_url,source_name,relevance,total,total_pages,next_page,status,bytes,last_error,updated_at)
            VALUES(?,?,?,?,?,1,?,?,?,?) ON CONFLICT(base_url) DO UPDATE SET
            source_name=excluded.source_name,relevance=excluded.relevance,
            total=excluded.total,total_pages=excluded.total_pages,
            status=CASE WHEN hosts.status IN ('fetching','done') THEN hosts.status ELSE excluded.status END,
            bytes=hosts.bytes+excluded.bytes,last_error=excluded.last_error,updated_at=excluded.updated_at""",
            (base,name,rel,total,tp,st,nb,err,now())); con.commit()
    return (base, name, total, st, nb)

def probe_all(con, workers=12):
    lock = threading.Lock(); results = []
    print(f"probing {len(CANDIDATES)} candidates...", flush=True)
    with ThreadPoolExecutor(max_workers=workers) as ex:
        futs = [ex.submit(probe_one, con, lock, c) for c in CANDIDATES]
        for f in as_completed(futs):
            r = f.result(); results.append(r)
            if r[3] == "ok":
                print(f"  OK total={r[2]:>9,} {r[0]} ({r[1]})", flush=True)
    ok = [r for r in results if r[3]=="ok"]
    ok.sort(key=lambda r: -(r[2] or 0))
    print(f"probe done: {len(ok)}/{len(results)} working, sum totals={sum(r[2] or 0 for r in ok):,}, "
          f"probe bytes={sum(r[4] for r in results):,}", flush=True)
    from collections import Counter
    print("probe statuses:", dict(Counter(r[3] for r in results)), flush=True)
    return ok

class Fetcher:
    def __init__(self, con, target):
        self.con = con; self.lock = threading.Lock(); self.target = target
        self.start_count = con.execute("SELECT COUNT(*) FROM entries").fetchone()[0]
        self.inserted_run = 0; self.bytes_run = 0; self.pages_run = 0
        self.pages_since_commit = 0
        self.t0 = time.time()
    def reached(self):
        with self.lock:
            return (self.start_count + self.inserted_run) >= self.target
    def fetch_host(self, base, name, rel, total):
        with self.lock:
            row = self.con.execute(
                "SELECT next_page,total_pages,status FROM hosts WHERE base_url=?", (base,)).fetchone()
        if not row: return (base, 0, 0, "missing")
        page, total_pages, status = row[0] or 1, row[1], row[2]
        if status in ("done","stopped_403","stopped_429"):
            return (base, 0, 0, status)
        # total_pages from probe was for per_page=1; recompute for 100, verify from headers on page fetch
        est_pages = (total + 99)//100 if total else None
        fetched = inserted = nbytes_host = 0; consec_err = 0; last_start = 0.0
        final_status = "fetching"; conn = HostConn()
        while True:
            if est_pages and page > est_pages:
                final_status = "done"; break
            if self.reached():
                final_status = "paused_target"; break
            url = posts_url(base, page, 100)
            with self.lock:
                d = self.con.execute("SELECT status FROM done WHERE url=?", (url,)).fetchone()
            if d and d[0] == "ok":
                page += 1; continue
            wait = PACE - (time.time() - last_start)
            if wait > 0: time.sleep(wait)
            last_start = time.time()
            try:
                status_http, hdrs, raw, nb = fetch_url(url, timeout=30)  # HostConn keep-alive stalls via egress proxy; urllib proven
            except Exception as e:
                consec_err += 1
                if consec_err >= 3:
                    final_status = "error_stop"; self._host_update(base, page, final_status, 0,0,0, f"{type(e).__name__}: {e}"[:200]); break
                time.sleep(2); continue
            nbytes_host += nb
            with self.lock: self.bytes_run += nb
            if status_http in (403, 429):
                final_status = f"stopped_{status_http}"
                self._host_update(base, page, final_status, nb, 0, 0, f"HTTP {status_http}")
                break
            if status_http != 200:
                # WP invalid page => past end
                if status_http == 400 and b"rest_post_invalid_page_number" in raw:
                    final_status = "done"; break
                consec_err += 1
                if consec_err >= 3:
                    final_status = "error_stop"
                    self._host_update(base, page, final_status, nb, 0, 0, f"HTTP {status_http}")
                    break
                time.sleep(2); continue
            try:
                data = json.loads(raw.decode("utf-8","replace"))
                if not isinstance(data, list): raise ValueError("not a list")
            except Exception as e:
                consec_err += 1
                if consec_err >= 3:
                    final_status = "error_stop"; self._host_update(base, page, final_status, nb,0,0,str(e)[:200]); break
                time.sleep(2); continue
            consec_err = 0
            hdr_total = hdrs.get("x-wp-total"); hdr_pages = hdrs.get("x-wp-totalpages")
            if hdr_total:
                try:
                    total = int(hdr_total); est_pages = (total + 99)//100
                except Exception: pass
            fetched_at = now(); rows = []
            for it in data:
                if not isinstance(it, dict): continue
                link = (it.get("link") or "").strip()
                title = clean((it.get("title") or {}).get("rendered",""))
                published = (it.get("date") or "").strip()
                if not link.startswith("http") or not title or len(published) < 10:
                    continue
                if published[:4] < "2000" or not published[:4].isdigit():
                    continue
                snippet = clean(((it.get("excerpt") or {}).get("rendered","") or "")[:1000])[:300]
                h = hashlib.sha1(link.lower().strip().encode("utf-8")).hexdigest()
                rows.append((h, name, "wordpress_api", title, link, published,
                             fetched_at, "A", rel, snippet))
            with self.lock:
                before = self.con.total_changes
                self.con.executemany(
                    "INSERT OR IGNORE INTO entries VALUES(?,?,?,?,?,?,?,?,?,?)", rows)
                ins = self.con.total_changes - before
                self.con.execute(
                    "INSERT INTO done(url,n,status) VALUES(?,?,'ok') "
                    "ON CONFLICT(url) DO UPDATE SET n=excluded.n,status='ok'", (url, len(rows)))
                self.con.execute(
                    """UPDATE hosts SET next_page=?, status='fetching', total=?, total_pages=?,
                       bytes=bytes+?, fetched=fetched+?, inserted=inserted+?, updated_at=?
                       WHERE base_url=?""",
                    (page+1, total, est_pages, nb, len(rows), ins, now(), base))
                self.pages_since_commit += 1
                if self.pages_since_commit >= 25:  # batched commit; uncommitted pages refetch on resume, dedup-safe
                    self.con.commit(); self.pages_since_commit = 0
                self.inserted_run += ins; self.pages_run += 1
                run_total = self.start_count + self.inserted_run
            fetched += len(rows); inserted += ins; page += 1
            if page % 50 == 0 or len(data) < 100:
                print(f"[{time.time()-self.t0:7.0f}s] {name}: page {page-1}/{est_pages} "
                      f"host_ins={inserted:,} corpus={run_total:,} bytes_run={self.bytes_run/1e6:.0f}MB",
                      flush=True)
            if len(data) == 0:
                final_status = "done"; break
        conn.close()
        self._host_update(base, page, final_status, 0, 0, 0, "")
        print(f"HOST END {name} {base} status={final_status} fetched={fetched:,} "
              f"inserted={inserted:,} bytes={nbytes_host/1e6:.1f}MB next_page={page}", flush=True)
        return (base, fetched, inserted, final_status)
    def _host_update(self, base, page, status, nb, fetched, ins, err):
        with self.lock:
            self.con.execute(
                """UPDATE hosts SET next_page=?, status=?, bytes=bytes+?,
                   fetched=fetched+?, inserted=inserted+?,
                   last_error=CASE WHEN ?='' THEN last_error ELSE ? END, updated_at=?
                   WHERE base_url=?""",
                (page, status, nb, fetched, ins, err, err, now(), base))
            self.con.commit(); self.pages_since_commit = 0

def stats(con):
    n = con.execute("SELECT COUNT(*) FROM entries").fetchone()[0]
    print(f"entries={n:,}")
    print("by relevance:", con.execute(
        "SELECT relevance,COUNT(*) FROM entries GROUP BY 1 ORDER BY 2 DESC").fetchall())
    print("by tier:", con.execute(
        "SELECT tier,COUNT(*) FROM entries GROUP BY 1").fetchall())
    print("date range:", con.execute(
        "SELECT MIN(published),MAX(published),COUNT(DISTINCT source_name) FROM entries").fetchone())
    print("hosts bytes total:", con.execute("SELECT COALESCE(SUM(bytes),0) FROM hosts").fetchone()[0])
    for r in con.execute("""SELECT base_url,source_name,total,next_page,status,bytes,fetched,inserted,last_error
                            FROM hosts ORDER BY COALESCE(total,0) DESC"""):
        print(r)
    print("sample:")
    for r in con.execute("SELECT source_name,published,title,link FROM entries ORDER BY RANDOM() LIMIT 5"):
        print(" ", r)

def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("cmd", choices=["probe","fetch","all","stats"], nargs="?", default="all")
    ap.add_argument("--target", type=int, default=2_000_000)
    ap.add_argument("--workers", type=int, default=12)
    args = ap.parse_args()
    con = init_db(); t0 = time.time()
    if args.cmd in ("probe","all"):
        probe_all(con)
    if args.cmd in ("fetch","all"):
        # Largest-first within relevance tiers (Egyptian/Arabic, then global
        # finance/news, then general): pure total order would be ~100% US
        # Tribune papers (Chicago alone advertises 3.17M posts).
        hosts = con.execute("""SELECT base_url,source_name,relevance,total FROM hosts
            WHERE status IN ('ok','fetching','paused_target','error_stop') AND total>0
            ORDER BY CASE relevance WHEN 'egypt_finance_media' THEN 0
                     WHEN 'global_finance_media' THEN 1 ELSE 2 END,
                     total DESC""").fetchall()
        print(f"fetching {len(hosts)} hosts, sum totals={sum(h[3] for h in hosts):,}, target={args.target:,}", flush=True)
        fx = Fetcher(con, args.target)
        with ThreadPoolExecutor(max_workers=args.workers) as ex:
            futs = [ex.submit(fx.fetch_host, *h) for h in hosts]
            for f in as_completed(futs):
                try: print("done:", f.result(), flush=True)
                except Exception as e: print("host exception:", repr(e), flush=True)
        print(f"fetch run: inserted={fx.inserted_run:,} pages={fx.pages_run:,} "
              f"bytes={fx.bytes_run:,} ({fx.bytes_run/1e6:.1f} MB) elapsed={time.time()-t0:.0f}s", flush=True)
    stats(con)
    print(f"total elapsed {time.time()-t0:.0f}s; db={DB} size={DB.stat().st_size/1e6:.1f}MB")

if __name__ == "__main__":
    main()
