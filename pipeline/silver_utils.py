import json
import pandas as pd

import config as cfg
from utils import dates_between, parse_ts, utc_now, log, write_watermark


# Define the numeric fields and their standardized column names
# to maintain a consistent Silver schema across ingestion batches,
# even when optional API fields are missing.
NUMERIC = {
    'votes_up': 'votes_up', 'votes_funny': 'votes_funny',
    'weighted_vote_score': 'weighted_vote_score', 'comment_count': 'comment_count',
    'author.num_reviews': 'author_review_count',
    'author.playtime_forever': 'lifetime_minutes',
    'author.playtime_at_review': 'playtime_at_review_minutes',
    'author.playtime_last_two_weeks': 'recent_playtime_minutes',
}

# define fields that should be stored as nullable Boolean values so missing values remain distinct from False.
BOOLEAN = ['voted_up', 'steam_purchase', 'received_for_free', 'written_during_early_access',
           'refunded', 'primarily_steam_deck']


# Use bounded phrases and gaming vocabulary rather than matching every negative adjective.
# Review-level recommendation is a filter, not proof that each mention is a complaint.
COMPLAINTS = {
    'is_cheating_complaint': (
        r'\b(?:'
        r'cheat(?:s|er|ers|ing|ed)?|hackers?|hacking|hacks?|haacks?|hax|cheat[ -]?ers?|'
        r'aim[ -]?bots?|wall[ -]?hacks?|spin[ -]?bots?|trigger[ -]?bots?|rage[ -]?hack\w*|'
        r'recoil script\w*|no[ -]?recoil scripts?|esp hacks?|aim hacks?|anti[ -]?cheats?|'
        r'cheat[ -]?o?s?|cheat[ -]?ing|ch[ea]{2}t[ -]?ers?|cheater infested|'
        r'h[ae]{1,2}ckers?|h[ae]{1,2}cks?|(?:recoil|wall|speed|aim|radar|trigger|movement) [ -]?hacks?|'
        r'wall[ -]?hack\w*|aim[ -]?assist hacks?|aim[ -]?bot\w*|spin[ -]?bot\w*|'
        r'trigger[ -]?bot\w*|silent aim|ragebot\w*|rage[ -]?cheat\w*|no[ -]?clip\w*|'
        r'cheat clients?|cheat software|(?:recoil|aim) script[ -]?users?|(?:recoil|aim) macro[ -]?users?|'
        r'recoil macro\w*|(?:using|uses|use) (?:walls|scripts|macros)|(?:cheat|hack) detection|'
        r'undetected (?:cheats?|hacks?)|(?:bypass\w*|evad\w*) (?:the )?anti[ -]?cheat|'
        r'(?:fix|broken|useless|trash|bad|no|nonexistent) (?:\w+ ){0,2}(?:vac(?:net| live)?|anti[ -]?cheat)|'
        r"vac(?:net| live)? (?:is )?(?:bad|useless|broken|trash|doesn\'?t work)|"
        r'cronus(?: zen)?|xim(?:mers?| apex| matrix)?|strike[ -]?pack\w*|rewasd|'
        r'(?:shoot\w*|kill\w*|track\w*) (?:\w+ ){0,3}through (?:solid )?walls? (?:with|without) (?:\w+ ){0,3}(?:cheats?|vision|recoil)|'
        r'scripters?|cheet(?:s|ers?|ing)|cheeters?|hack[ -]?users?|recoil[ -]?scripters?|'
        r'(?:wall|aim|recoil) ha[ck]{2,4}s?'
        r')\b'
    ),
    'is_matchmaking_complaint': (
        r'\b(?:'
        r'match[ -]?making|smurf\w*|sbmm|skill[ -]based match\w*|(?:unbalanced|uneven|lopsided|one[ -]sided|unfair|stacked) (?:teams?|matches?|lobbies)|'
        r'(?:bad|poor|terrible|awful|garbage) match quality|match quality (?:\w+ ){0,4}(?:bad|buns|awful|trash)|'
        r'(?:skill|rank) (?:gap|disparit\w*|mismatch\w*)|queue times?|ranked placement|'
        r'matched (?:\w+ ){0,4}(?:against|with) (?:\w+ ){0,3}(?:higher|lower)[ -]ranked|'
        r'(?:steamroll\w*|stomp\w*) (?:every|most) match\w*|(?:roll|stomp) the enemy team|'
        r'eomm|engagement[ -]?optimi[sz]ed match\w*|skill[ -]?(?:based|matched) (?:queues?|lobbies|match\w*)|'
        r'matching (?:system|mechanism)|match[ -]?maker\w*|(?:rank(?:ed|ing)?|elo|mmr|rating|competitive) (?:system|mechanism|matchmaking|placement|distribution|reset)|'
        r'(?:bad|broken|unfair|rigged|trash|garbage|terrible|dogshit) (?:\w+ ){0,2}(?:rank(?:ed|ing)?|elo|mmr|matchmaking|match[ -]?maker|matching) (?:system|mechanism|experience)?|'
        r'(?:sweaty|sweat[ -]?filled|tryhard|smurf[ -]?filled|bot[ -]?filled) (?:lobbies|teams?|matches?)|'
        r'(?:lobbies|matches) (?:\w+ ){0,3}(?:full of|filled with) (?:sweats?|tryhards?|smurfs?|bots?)|'
        r'(?:vs|versus|against|matched with|matched against) (?:\w+ ){0,3}(?:sweats?|tryhards?|higher ranks?|grandmasters?|champions?|predators?)|'
        r'(?:bronze|silver|gold|plat(?:inum)?|diamond|emerald|master|grandmaster|champion|predator) (?:\w+ ){0,3}(?:vs|versus|against|with) (?:\w+ ){0,2}(?:bronze|silver|gold|plat(?:inum)?|diamond|emerald|master|grandmaster|champion|predator)|'
        r'(?:forced|rigged|manipulated) (?:win[ -]?rates?|loss streaks?|match\w*|queues?)|'
        r'(?:forced|rigged) 50\s*%|losers? queue|winners? queue|loss streak\w*|'
        r'(?:queue|matchmaking) (?:\w+ ){0,3}(?:takes forever|too long|never finds|stuck|broken)|'
        r'(?:long|endless|infinite|hour[ -]long) (?:queue|queuing|queueing)\b|'
        r'(?:solo[ /-]?duo|flex) (?:ranked|queue)|(?:remov\w*|ban\w*|no|restrict\w*) (?:\w+ ){0,3}(?:[2345]|two|three|four|five)[ -]?stacks?|'
        r'(?:[2345]|two|three|four|five)[ -]?stacks? (?:\w+ ){0,3}(?:removed|banned|restricted|anymore)|'
        r"(?:can\'?t|cannot|unable to) (?:\w+ ){0,3}(?:queue|play) (?:\w+ ){0,4}(?:with friends|as (?:a )?(?:four|4|five|5)|ranked together)|"
        r'(?:team|teammates?) (?:\w+ ){0,4}(?:beginners?|newbies?|new players?) (?:\w+ ){0,5}(?:enemy|opponent)|'
        r'(?:opponents?|enemy team) (?:\w+ ){0,4}(?:skilled|experienced|higher rank)|'
        r'trust[ -]?factor (?:\w+ ){0,3}(?:dead|broken|low|bad|ruined)|(?:ranked|competitive) (?:\w+ ){0,3}(?:split in two|split into|sucks|is terrible|is broken)|'
        r"(?:can\'?t|cannot|unable to|los\w+ the ability to) (?:\w+ ){0,4}(?:queue|play) (?:\w+ ){0,5}(?:[2345]|two|three|four|five)[ -]?stacks?|"
        r"(?:can\'?t|cannot|no longer) (?:\w+ ){0,3}(?:[2345]|two|three|four|five)[ -]?stack|"
        r'(?:remov\w*|restrict\w*|restict\w*|ban\w*|disabl\w*) (?:\w+ ){0,3}(?:solo|duo|trio|party) (?:queues?|ranked|games?|matches?)|'
        r'(?:rank|ranked|elo|mmr) (?:\w+ ){0,3}(?:stuck|unfair|inaccurate|rigged)|'
        r'stuck in (?:my|the|a) rank|(?:enemy team|opposing team|opponents?) (?:\w+ ){0,5}(?:incredibly skilled|much better|way better)|'
        r'(?:my|own) team (?:\w+ ){0,4}(?:full of|filled with) (?:\w+ ){0,2}(?:beginners?|newbies?|noobs?)|'
        r'(?:sweats?|tryhards?) (?:\w+ ){0,3}(?:casual|quick match|unranked)|'
        r'(?:casual|quick match|unranked) (?:\w+ ){0,3}(?:sweats?|tryhards?)'
        r')\b'
    ),
    'is_performance_complaint': (
        r'\b(?:'
        r'lag(?:s|gy|ging|ged)?|fps|stutter\w*|crash\w*|disconnect\w*|latency|'
        r'optimi[sz]ation|freez(?:e|es|ing)|black screens?|frame[ -]?rate drops?|'
        r'(?:low|poor|unstable|dropping) frame[ -]?rates?|frame[ -]?rate (?:\w+ ){0,4}(?:dip\w*|drop\w*|tank\w*)|'
        r'(?:bad|poor|shitty|terrible|awful) performance|rubber[ -]?band\w*|'
        r'slow loading|taking forever to load|loading (?:screen|loop) (?:\w+ ){0,3}(?:stuck|forever)|'
        r'server (?:issues?|problems?|instability|errors?|outages?|timeouts?)|'
        r"(?:bad|garbage|unstable) servers?|(?:can'?t|couldn'?t|cannot|unable to|won'?t|doesn'?t|don'?t|fails? to) (?:\w+ ){0,3}(?:launch|start|boot|lunch)|"
        r'(?:launch|startup|connection) (?:failures?|errors?|timeouts?)|(?:high|bad) ping|'
        r'memory leaks?|packet[ -]?loss|network (?:error\w*|issue\w*|problem\w*|lag|timeout\w*)|'
        r'connection (?:lost|issues?|problems?|unstable|timed out)|(?:lost|losing) connection|'
        r'ping (?:\w+ ){0,3}(?:high|spikes?|unstable|terrible)|(?:\d{3,}|high|spiking) (?:ms|ping)\b|'
        r'(?:bad|poor|unstable) (?:netcode|sub[ -]?tick|tick[ -]?rate)|desync\w*|'
        r'(?:broken|bad|poor|terrible) net[ -]?code|(?:server|servers) (?:\w+ ){0,3}(?:sucks?|trash|ass|shit|garbage|down|unplayable|overloaded|made of sticks)|'
        r'(?:shit\w*|awful|terrible|poor) servers?|(?:unoptimi[sz]ed|poorly optimi[sz]ed|not optimi[sz]ed|badly optimi[sz]ed)|'
        r'frame[ -]?(?:drops?|dips?|spikes?|pacing)|(?:low|terrible|poor|unstable) framerate|'
        r"slideshow|micro[ -]?stutter\w*|(?:can\'?t|cannot|couldn\'?t|won\'?t|doesn\'?t|don\'?t|unable to|fails? to) (?:\w+ ){0,4}(?:open|load|boot|start[ -]?up|launch) (?:the )?(?:game|app|program|at all|up|properly)?|"
        r'(?:takes?|taking) forever to (?:open|start|launch|boot|load)|(?:load\w*|launch\w*|start[ -]?up) (?:\w+ ){0,3}(?:takes? (?:forever|\d+ (?:minutes?|hours?|days?))|too long)|'
        r'(?:stuck|hang\w*|freez\w*) (?:\w+ ){0,3}(?:loading|bootstrap|splash|black screen|start[ -]?up)|'
        r'(?:loading|splash) screen (?:\w+ ){0,3}(?:forever|stuck|freeze\w*)|'
        r'(?:shaders?|shader compilation) (?:\w+ ){0,4}(?:load\w*|compil\w*) (?:\w+ ){0,2}(?:forever|too long|slow)|'
        r'wait (?:\w+ ){0,5}(?:minutes?|hours?) for shaders|(?:kicked|removed) (?:\w+ ){0,3}(?:mid[ -]?game|from (?:every|the) (?:game|match)|out of (?:the )?(?:game|match))|'
        r'(?:game|client) (?:\w+ ){0,3}(?:closes|shuts down|stops responding|not responding)|'
        r'(?:fatal|directx|dxgi|gpu|driver|engine|launch|launcher|startup) errors?|'
        r'(?:unsupported|incompatible) (?:hardware|gpu|cpu|drivers?)|(?:high|excessive) (?:cpu|gpu|ram|memory) usage|'
        r'\d+\s?fps|\d+\s?ms ping|fps (?:\w+ ){0,4}(?:gone from|down to|drops?|dips?)|'
        r'(?:runs?|running|run) (?:\w+ ){0,2}(?:like (?:shit|crap|garbage|ass)|poorly|terribly)|'
        r"(?:doesn\'?t|does not|won\'?t) (?:\w+ ){0,3}run (?:at all|properly|on)|"
        r'(?:issues?|problems?|trouble|difficulty) (?:\w+ ){0,3}(?:loading in|launching|starting|connecting)|'
        r"(?:cannot|can\'?t|couldn\'?t|unable to) (?:\w+ ){0,3}load (?:into|in to) (?:the )?(?:game|match)|"
        r'\bno (?:regional )?servers? for\b|(?:server|servers) (?:\w+ ){0,3}(?:too far|not available)|'
        r'(?:launch|start[ -]?up) (?:time|times) (?:\w+ ){0,3}(?:long|ridiculous|minutes?)|'
        r'(?:huge|massive|bloated|ridiculous) (?:install|download|file|game) size|'
        r'(?:game|install) size (?:\w+ ){0,3}(?:too big|balloon\w*|huge|ridiculous)'
        r')\b'
    ),
    'is_monetization_complaint': (
        r'\b(?:'
        r'moneti[sz]ation|micro[ -]?transactions?|pay[ -]?to[ -]?win|p2w|loot[ -]?boxes|'
        r'battle[ -]?passes?|overpriced|price goug\w*|paid (?:skins?|content|dlcs?)|'
        r'pay[ -]?walls?|cash[ -]?grabs?|dlcs?|war[ -]?(?:bonds?|bands?)|super[ -]?credits?|'
        r'premium currency|(?:predatory|greedy) (?:pricing|business|practices|moneti[sz]ation)|'
        r'(?:only|just) (?:\w+ ){0,3}(?:for money|for profit)|milk\w* (?:it|the game) dry|'
        r'fill\w* (?:their )?pockets|(?:sell|selling) (?:\w+ ){0,3}(?:skins|weapons)|'
        r'(?:force\w*|mak\w*) (?:\w+ ){0,3}(?:spend|pay) (?:more )?money|(?:prioriti[sz]\w*|care\w* (?:more )?about) (?:profits?|money|revenue)|'
        r'gambl\w* (?:for|with) (?:\w+ ){0,3}(?:currency|credits?|loot|money)|'
        r'moneti[sz]\w*|micro[ -]?transaction\w*|cash[ -]?(?:grab\w*|cow\w*)|'
        r'money[ -]?(?:grab\w*|grubb\w*|hungry)|(?:predatory|corporate|biblical|unreal) greed|'
        r'greed(?:y|iness)?|(?:premium|paid|monthly|yearly|annual|mandatory) (?:subscriptions?|passes?|membership\w*)|'
        r'subscription (?:system|model|fee|service)|subscriptions?|(?:pay\w*|spend\w*|charge\w*) (?:\w+ ){0,3}(?:for ranked|for competitive|for skins|for cosmetics|for content|for packs|to play ranked|real money|more money)|'
        r'(?:paid|purchased) ranked access|\$\s*\d+(?:\.\d+)? (?:to play|for (?:ranked|a skin|skins|cosmetics|a pack|a pass|content))|'
        r'\d+\s*(?:bucks|dollars|euros) (?:for (?:a skin|skins|cosmetics|a pass|ranked)|to play ranked)|'
        r'(?:skin|cosmetic|bundle|pack|pass|dlc|item) (?:prices?|pricing|costs?) (?:\w+ ){0,3}(?:absurd|ridiculous|insane|too high|expensive|outrageous)|'
        r'(?:expensive|overpriced|ridiculous) (?:skins?|cosmetics?|bundles?|packs?|passes?|dlcs?)|'
        r'shark[ -]?cards?|virtual currency|(?:buy|buying|purchase\w*|pay\w* for) (?:\w+ ){0,2}(?:vc|v[ -]?bucks|coins|credits|gems)|'
        r'(?:paid|premium) (?:currency|coins|credits|tokens)|(?:gambl\w*|casino|lootbox\w*|gacha|slot machine\w*)|'
        r'(?:case|pack) (?:opening|odds)|(?:rigged|terrible|bad) (?:pack odds|drop rates?)|'
        r'(?:empty\w*|drain\w*|suck\w*) (?:\w+ ){0,3}(?:wallets?|bank accounts?)|'
        r"(?:want\w*|only care\w* about) (?:your|our|players\'?|the) money|(?:cost\w*|charg\w*) (?:\w+ ){0,2}extra|"
        r'(?:regret|regretted) (?:\w+ ){0,3}(?:paying|buying) (?:the )?full price|'
        r'(?:not|never) worth (?:the )?full price|(?:price|pricing) (?:\w+ ){0,3}(?:too high|ridiculous|absurd|insane)|'
        r'(?:buy\w*|purchas\w*) (?:\w+ ){0,3}(?:their|thier|another|new) passes?|'
        r'(?:money|cash) (?:\w+ ){0,3}(?:milk\w*|grab\w*)|(?:feel|feels|felt) robbed of (?:\w+ ){0,3}(?:bucks|dollars|money)|'
        r'(?:yearly|annual) releases? (?:\w+ ){0,3}(?:cash grab|money grab)|'
        r'(?:same|identical) game (?:\w+ ){0,3}(?:full price|every year)'
        r')\b'
    ),
    'is_bug_complaint': (
        r'\b(?:'
        r'bugs?|buggy|buggier|buggiest|glitch\w*|broken (?:missions?|quests?|features?|abilities|mechanics|armor|armour|hitboxes)|'
        r'(?:missions?|quests?|features?|abilities|mechanics|armor|armour) (?:\w+ ){0,3}(?:broken|malfunction\w*)|'
        r'progression (?:errors?|bugs?)|clipping|hit registration|(?:stuck|trapped) (?:in|under|inside) (?:\w+ ){0,3}(?:terrain|walls?|objects?|geometry)|'
        r'(?:interact\w*|arm\w*|activat\w*) (?:\w+ ){0,4}(?:instantly kills?|kills? you)|'
        r"kills? you if you (?:\w+ ){0,4}(?:arm|activate|interact)|(?:mission|quest|objective) (?:\w+ ){0,4}(?:won[’\']?t complete|doesn[’\']?t register)|"
        r'soft[ -]?lock\w*|bugg\w*|buging|bugged out|glitc?h\w*|bug[ -]?ridden|'
        r'game[ -]?breaking (?:bugs?|glitches?|issues?)|(?:hit[ -]?reg\w*|hit[ -]?detection|bullet registration)|'
        r"(?:shots?|hits?|bullets?) (?:\w+ ){0,3}(?:not register\w*|don\'?t register|doesn\'?t register|register\w* late)|"
        r"(?:audio|sound|footsteps?) (?:\w+ ){0,3}(?:bugg\w*|broken|missing|doesn\'?t work|don\'?t work)|"
        r'(?:sink\w*|clip\w*|fall\w*|walk\w*|teleport\w*) (?:\w+ ){0,2}(?:through|into|under) (?:the )?(?:ground|terrain|walls?|floor|map)|'
        r'(?:invisible|missing) (?:walls?|textures?|models?|enemies)|not render\w*|'
        r"(?:lost|missing|disappeared|never received|didn\'?t receive) (?:\w+ ){0,4}(?:inventory|operators?|cosmetics?|rewards?|credits|items?|packs?|progression)|"
        r"(?:items?|rewards?|packs?|credits|operators?) (?:\w+ ){0,4}(?:missing|disappeared|weren\'?t in|never arrived)|"
        r"(?:menus?|buttons?|controls?|missions?|quests?|features?|co[ -]?op|stratagems?|hellpods?) (?:\w+ ){0,4}(?:doesn\'?t work|don\'?t work|not working|stopped working|broken)|"
        r"(?:can\'?t|cannot|unable to) (?:\w+ ){0,3}(?:complete|finish|progress to) (?:\w+ ){0,3}(?:quest|mission|objective|season)|"
        r'(?:save|profile|game) (?:data|files?) (?:\w+ ){0,3}(?:corrupt\w*|lost|deleted)|'
        r'(?:corrupt\w*|broken) (?:save|game files?)|(?:soft[ -]?lock|hard[ -]?lock)\w*|'
        r'(?:bullets?|shots?|hits?) register (?:\w+ ){0,3}(?:days?|seconds?|late|after impact)|'
        r'(?:unregistered|missing) hits?|(?:game|ui|menu|interface|controls?) (?:\w+ ){0,3}(?:bugged|bugging|glitched|broken)|'
        r'(?:broken|buggy|glitched) (?:ui|hud|menu|interface|controls?)'
        r')\b'
    ),
    'is_gameplay_complaint': (
        r'\b(?:'
        r'balanc(?:e|ed|ing)|unbalen[cs]\w*|unbalanc\w*|(?:bad|poor|terrible|horrible|clunky|boring|unfun|awful) gameplay|'
        r'gameplay (?:\w+ ){0,3}(?:sucks?|bad|awful|terrible|boring|unfun)|overpowered|'
        r'underpowered|nerf\w*|buff\w*|(?:bad|unfair|ridiculous|artificial|poor|absurd) difficult(?:y|ies)|'
        r'(?:game|(?:bad|poor|terrible|horrible|clunky|boring|unfun|awful) gameplay|gameplay (?:\w+ ){0,3}(?:sucks?|bad|awful|terrible|boring|unfun)|combat) mechanics|'
        r'(?:bad|terrible|dumb) animations?|(?:too|impossibly) (?:hard|easy)|'
        r'(?:bad|poor|clunk\w*|unresponsive) (?:controls|combat|movement)|(?:unfair|poor) difficulty|'
        r'over[ -]?kitted|(?:ridiculously|too|other) op|op (?:abilit\w*|weapons?|characters?)|'
        r'plot armor|plot armour|spawn[ -]?kill\w*|bullet spread|recoil (?:is|feels) (?:\w+ ){0,2}(?:bad|awful|terrible)|'
        r'(?:weak|useless|underpowered) weapons?|weapons? (?:\w+ ){0,4}(?:weak|useless)|'
        r'(?:bad|horrid|poor|terrible|unfun) (?:game|character|combat) design|'
        r'(?:clunky|clunkiest|sluggish) (?:experience|aiming|movement)|(?:enemies|bots) (?:\w+ ){0,4}(?:instant kills?|too accurate|hit every shot)|'
        r'(?:low|high|bad) time[ -]to[ -]kill|(?:unfair|broken) hitboxes|(?:game[ -]?play|gun[ -]?play|shooting|aiming|movement|defen[cs]e|offen[cs]e|dribbling|combat|mechanics?|meachanics|controls?|recoil|damage distribution|hitboxes?) (?:\w+ ){0,3}(?:sucks?|terrible|bad|broken|awful|trash|dogshit|clunky|unfair|ridiculous|too strong|too weak)|'
        r'(?:bad|poor|terrible|awful|trash|clunky|broken|unfair) (?:game[ -]?play|gun[ -]?play|shooting|aiming|movement|defen[cs]e|offen[cs]e|dribbling|combat|mechanics?|controls?|recoil|damage distribution|hitboxes?)|'
        r'(?:over|under)[ -]?(?:powered|tuned|kitted)|(?:weapons?|abilities|heroes|characters?|enemies|bots|operators?|layups?|jumpshots?) (?:\w+ ){0,4}(?:too strong|too weak|ridiculous|too accurate|are op|is op|unusable)|'
        r'(?:op|broken) (?:meta|characters?|heroes|abilities|weapons?|layups?)|'
        r'(?:one|insta|instant)[ -]?(?:shot|kill)\w*|(?:spawn|door)[ -]?camp\w*|'
        r'rag[ -]?doll\w* (?:spam|hell|fest)|(?:too much|constant|endless) rag[ -]?doll\w*|'
        r'(?:bad|broken|unfair|ridiculous|stale) meta|(?:meta|skill gap) (?:\w+ ){0,3}(?:broken|unfair|nonexistent)|'
        r'(?:unfair|cheap) duels?|(?:dynamic shooting|green window|shot timing|shot meter) (?:\w+ ){0,4}(?:bad|terrible|worst|shrink\w*|broken|sucks?)|'
        r'(?:shrink\w*|tiny|small) (?:the )?green window|(?:layups?|jump[ -]?shots?) (?:\w+ ){0,3}(?:impossible|broken|op|unfair)|'
        r'(?:aim assist|aim[ -]?assist) (?:\w+ ){0,3}(?:op|broken|overpowered|too strong|unfair)|'
        r'(?:poor|bad|terrible|broken) (?:map design|audio design|enemy ai|teammate ai)|'
        r'(?:ragdoll\w* ){2,}ragdoll\w*|(?:too much|endless|constant) (?:knockback|stun[ -]?lock\w*|crowd control)|'
        r'(?:game|mechanics|gunplay|shooting) (?:\w+ ){0,3}(?:reward\w*|favor\w*) (?:\w+ ){0,5}(?:noobs?|beginners?|unskilled|low skill)|'
        r'(?:no|zero) skill (?:required|needed)|(?:no|zero) chance (?:\w+ ){0,3}(?:on easy|on normal|against enemies)|'
        r'(?:damage|damage distribution|enemy accuracy) (?:\w+ ){0,4}(?:too high|too much|unfair|ridiculous|excessive)|'
        r'(?:heroes|characters|operators) (?:\w+ ){0,3}(?:crazy|ridiculous|excessive) (?:movement|mobility|damage|healing) (?:ability|abilities)?|'
        r"(?:can\'?t|cannot|unable to) (?:\w+ ){0,3}(?:skip|change|customi[sz]e) (?:\w+ ){0,3}(?:cutscenes?|character|controls?)|"
        r'(?:maps?|map design) (?:\w+ ){0,3}(?:bad|trash|wack|awful|terrible|unfair)'
        r')\b'
    ),
    'is_community_complaint': (
        r'\b(?:'
        r'harass\w*|verbal abuse|hate speech|toxic (?:players?|team ?mates?|community|chat|player ?base)|'
        r'grief\w*|trash[ -]?talk\w*|death threats?|team[ -]?kill\w*|(?:players?|team ?mates?) (?:\w+ ){0,3}(?:toxic|idiots|abusive)|'
        r'(?:team ?mates?|players?|entire team|enemy team) (?:\w+ ){0,4}(?:abandons?|abandoned|leaves?|left|rage[ -]?quits?)|'
        r'(?:racist|sexist|abusive) (?:players?|chat|team ?mates?)|(?:intentional|deliberate) (?:throwing|feeding)|'
        r'(?:afk|rage[ -]?quit\w*) (?:players?|team ?mates?)|toxici(?:ty|tyy)|'
        r'(?:community|player[ -]?base|players?|team[ -]?mates?|teamates?|tm8s?|chat) (?:\w+ ){0,5}(?:toxic|racist|homophobic|sexist|abusive|braindead|idiots)|'
        r'toxic (?:\w+ ){0,5}(?:player[ -]?base|community|players?|team[ -]?mates?|teamates?|tm8s?|chat)|'
        r'(?:racial|racist|homophobic|sexist) slurs?|racis[mt]|racisim|homophob\w*|'
        r'verbal harass\w*|abusive chat|team[ -]?kill\w*|\btk(?:ed|ing)\b|friendly fire (?:on purpose|intention\w*)|'
        r'throwers?|(?:throwing|feeding) (?:on purpose|intention\w*|deliberate\w*)|'
        r'(?:intentional|deliberate) (?:throw\w*|feed\w*|teamkill\w*)|(?:teammates?|teamates?|tm8s?|players?) (?:\w+ ){0,3}(?:afk|throw\w*|grief\w*|leav\w*|ragequit\w*)|'
        r'(?:afk|throw\w*|grief\w*) (?:teamates?|tm8s?)|(?:hate|fuck) (?:all )?(?:my )?(?:team[ -]?mates?|teamates?|tm8s?)|'
        r'(?:community|player[ -]?base) (?:\w+ ){0,3}(?:awful|horrible|worst|terrible|garbage)|'
        r'(?:awful|horrible|worst|terrible|garbage) (?:community|player[ -]?base)|'
        r'(?:players?|teammates?|teamates?|tm8s?) (?:\w+ ){0,4}(?:insult\w*|bully\w*|harass\w*|threaten\w*)|'
        r'(?:bully\w*|harass\w*) (?:new |other )?players?|(?:community|player[ -]?base|team[ -]?mates?|teamates?|tm8s?) (?:\w+ ){0,4}(?:brainless|obnoxious|antisocial|hostile)|'
        r'(?:brainless|braindead|abusive|hostile) (?:players?|team[ -]?mates?|teamates?|tm8s?)|'
        r'(?:door|roof|spawn)[ -]?camp\w* (?:\w+ ){0,3}(?:hours?|grief\w*)|(?:camp\w*|sitting|waiting) (?:\w+ ){0,3}(?:at|by|outside) (?:\w+ ){0,2}(?:door|base) for hours?|'
        r"(?:no|zero|lack of) (?:communication|teamwork)|(?:refus\w*|won\'?t) (?:\w+ ){0,3}(?:communicate|work as a team)"
        r')\b'
    ),
    'is_developer_complaint': (
        r'\b(?:'
        r'bad updates?|broken promises?|(?:unpopular|terrible|worst|awful) (?:updates?|patches?)|'
        r"(?:devs?|developers?|studio) (?:\w+ ){0,4}(?:do not|don'?t|never|refuse to|stopped) (?:\w+ ){0,3}(?:care|listen|fix\w*)|"
        r"(?:never|don'?t|do not) listen to (?:the )?(?:community|players|feedback)|"
        r'ignor\w* (?:\w+ ){0,3}(?:community|feedback)|(?:lost sight of|out of touch with) (?:\w+ ){0,3}(?:community|players|player base)|'
        r'(?:devs?|developers?|studio) (?:\w+ ){0,5}(?:apathetic|incompetent|out of touch)|'
        r'(?:devs?|developers?) (?:\w+ ){0,4}(?:updated|changed) (?:\w+ ){0,5}(?:bad|worse|ruin\w*)|'
        r'(?:updates?|patches?|changes?) (?:\w+ ){0,5}(?:ruin\w*|destroy\w*|made it worse|removed all fun)|'
        r'(?:updates?|patches?) (?:\w+ ){0,5}(?:not let|prevent\w*) (?:\w+ ){0,3}(?:play|log)|'
        r'(?:fix\w*|fixes) (?:\w+ ){0,4}(?:not|instead of) (?:\w+ ){0,2}updates?|'
        r'(?:against|in the face of) (?:\w+ ){0,3}(?:community feedback|what (?:your )?players want)|'
        r'(?:never|not|ever going to) (?:\w+ ){0,3}play[ -]?test\w*|(?:bugs?|issues?) (?:\w+ ){0,5}(?:unfixed|still exist|for years)|'
        r'(?:same|long[ -]?standing) bugs? (?:\w+ ){0,4}(?:exist|persist|unfixed)|'
        r'(?:balance|development) team should be fired|(?:new|latest|recent|last|this|every) (?:\w+ ){0,2}(?:update|patch|season) (?:\w+ ){0,4}(?:sucks?|ruin\w*|bad|terrible|awful|worse|ridiculous|unplayable|broke|break\w*)|'
        r'(?:update|patch|season) (?:\w+ ){0,4}(?:sucks?|made (?:the game|it) (?:worse|unplayable)|ruin\w*|broke the game)|'
        r'(?:worse|unplayable|broken) (?:with|after|since) (?:\w+ ){0,3}(?:each|every|latest|new) (?:update|patch)|'
        r'(?:devs?|developers?|studio|publishers?|arrowhead|ah|ubisoft|ubi|valve|blizzard|rockstar|krafton|facepunch|ea|respawn|netease|2k|visual concepts|sony) (?:\w+ ){0,5}(?:ruin\w*|destroy\w*|kill\w*|break\w*|clueless|greedy|incompetent|apathetic|lazy|hate (?:the )?players|hate (?:the )?player[ -]?base|disconnected|self[ -]?sabotage\w*|screwing around)|'
        r'(?:stupid|incompetent|clueless|lazy|greedy|terrible|horrible|useless|zero) (?:devs?|developers?|studio)|'
        r"(?:devs?|developers?) (?:\w+ ){0,5}(?:doesn\'?t|don\'?t|never|not) (?:\w+ ){0,3}play their (?:own )?game|"
        r"(?:devs?|developers?|studio|publishers?|arrowhead|ubisoft|ubi|valve|blizzard|rockstar|krafton|facepunch|ea|respawn|netease|2k) (?:\w+ ){0,5}(?:not listen\w*|forgotten how to listen|ignoring|don\'?t care|doesn\'?t care|lost sight|lost the plot|out of touch)|"
        r'(?:ignore\w*|ignor\w*|disregard\w*|disconnected (?:from|form)|out of touch with) (?:\w+ ){0,3}(?:the community|player[ -]?base|players|feedback|customers)|'
        r"(?:can\'?t|cannot|won\'?t|refuse to) (?:\w+ ){0,3}(?:read the room|listen to (?:the )?(?:community|customers|players))|"
        r'(?:poor|bad|terrible|horrible|worst|asinine|stupid|braindead|horrid) (?:\w+ ){0,2}(?:decisions?|choices?|direction|business practices)|'
        r'(?:game|studio) (?:\w+ ){0,3}(?:horrible direction|wrong direction)|'
        r'(?:no|zero|lack of|nonexistent|useless|terrible|bad|awful|unhelpful) (?:customer|player|technical) support|'
        r"(?:support|devs?|developers?) (?:\w+ ){0,4}(?:won\'?t help|does nothing|did nothing|no response|unresponsive|not respond\w*)|"
        r'(?:push\w*|releas\w*|add\w*) (?:\w+ ){0,4}(?:content|updates?|bundles?|skins?) (?:\w+ ){0,3}(?:without|instead of) (?:\w+ ){0,3}(?:fix\w*|address\w*)|'
        r'(?:unfixed|unaddressed) (?:bugs?|issues?) (?:\w+ ){0,3}(?:months?|years?)|'
        r'(?:false|misleading) advertis\w*|(?:promised|announced) (?:\w+ ){0,4}(?:never delivered|never happened|not delivered)|'
        r'(?:broken|unkept) promises?|(?:newest|latest|recent|new|last) update (?:\w+ ){0,5}(?:ridiculous|sucks?|awful|unplayable|terrible|ruined)|'
        r"(?:devs?|developers?|devolpers|studio|publishers?|arrowhead|ubisoft|ubi|valve|blizzard|rockstar|krafton|facepunch|ea|respawn|netease|2k) (?:\w+ ){0,5}(?:not listening|not fixing|hate (?:the )?idea|fucked up|don\'?t listen|refuse\w* to fix|not care)|"
        r'(?:fix(?:es)?|address\w*) (?:\w+ ){0,3}(?:bugs?|issues?|problems?) (?:\w+ ){0,4}(?:before|instead of) (?:\w+ ){0,3}(?:updates?|content|skins?|passes?)|'
        r"(?:promis\w*|say\w*|said) (?:\w+ ){0,5}(?:listen to|listening to) (?:\w+ ){0,3}(?:community|players|feedback) (?:\w+ ){0,5}(?:don\'?t|didn\'?t|never)|"
        r'(?:fix|fixes) (?:\w+ ){0,2}not (?:\w+ ){0,2}updates?|(?:devs?|developers?|studio) (?:\w+ ){0,5}(?:not addressing|before actually addressing|uninterested in listening)|'
        r'(?:devs?|developers?|devolpers|studio|arrowhead|ubisoft|valve|blizzard|rockstar|krafton|facepunch) (?:\w+ ){0,5}(?:should|would|could|will|must) (?:\w+ ){0,3}listen to (?:\w+ ){0,3}(?:player[ -]?base|community|feedback)'
        r')\b'
    ),
    'is_account_access_complaint': (
        r'\b(?:'
        r"log[ -]?in (?:issues?|problems?|errors?|failures?)|(?:can'?t|couldn'?t|cannot|unable to|won'?t|doesn'?t let|does not let|not let|prevent\w*) (?:\w+ ){0,5}(?:log[ -]?(?:in|into)|sign[ -]?in)|"
        r'how (?:do|can) i log[ -]?in|account (?:locked|suspended|banned|restrictions?)|'
        r'(?:unfair|false|wrongful|permanent|vac|in[ -]game|unjustified) bans?|'
        r'(?:got|getting|was|were|been) banned|banned (?:me|for|without)|suspended for \d+|'
        r'(?:forced|required) (?:account linking|account creation|launchers?)|'
        r'(?:region|regional) (?:lock\w*|restrictions?)|(?:mod|modding) (?:restrictions?|bans?)|'
        '(?:can\'?t|cannot) use mods|(?:post[ -]?paid|pre[ -]?paid)[\\"]? (?:sms|phone)|'
        r'(?:sms|phone|identity|account) verification (?:\w+ ){0,3}(?:fail\w*|error\w*|required|issues?)|'
        r'(?:third[ -]party|extra|unnecessary) launchers?|bloatware|login[ -]?(?:banned|ban)|'
        r"(?:log|sign)[ -]?(?:in|into) (?:\w+ ){0,3}(?:doesn\'?t work|not working|fails?|error\w*|impossible)|"
        r"(?:can\'?t|couldn\'?t|cannot|won\'?t|unable to) (?:\w+ ){0,4}(?:access|enter) (?:\w+ ){0,2}(?:account|online|ranked)|"
        r'(?:false|flase|unfair|wrongful|random|unjust|unjustified|baseless|mistaken) (?:\w+ ){0,3}(?:ban\w*|vac(?:net| live)?|suspension)|'
        r'(?:ban\w*|suspend\w*|mute\w*) (?:\w+ ){0,3}(?:for no reason|without reason|without warning|wrongfully|unfairly)|'
        r'(?:vac|vacnet|vac live) bans?|(?:account|profile|progress) (?:\w+ ){0,3}(?:reset|wiped|lost|deleted|hacked|stolen|locked)|'
        r'(?:hack\w*|steal\w*|lost|reset) (?:\w+ ){0,3}(?:account|profile)|profile transfer|'
        r"account migration|account recovery|(?:phone|mobile|sms|number|2fa|mfa|authenticator|verification|verfication|authentication) (?:\w+ ){0,3}(?:required|mandatory|verification|verfication|authentication|not supported|doesn\'?t work|error|fails?|rejected)|"
        r'(?:require\w*|mandatory|forced|need\w*|have to give) (?:\w+ ){0,5}(?:phone number|2fa|mfa|authenticator|verification app|verfication app|sms)|'
        '(?:post|pre)[ -]?paid["\\\']? (?:phone|sms|number)|(?:phone|sms) (?:verification|authentication)|'
        r'(?:phone number|mobile number) (?:\w+ ){0,4}(?:not accepted|not valid|invalid|not supported|registered|attached)|'
        r'(?:mandatory|required|forced|third[ -]party|unnecessary|extra) (?:\w+ ){0,2}launchers?|'
        r'launcher (?:\w+ ){0,4}(?:broken|trash|garbage|sucks?|succs?|error\w*|prevent\w*|stopp\w*|unplayable)|'
        r"(?:broken|terrible|awful|trash|garbage) launchers?|(?:failed|unable|can\'?t|cannot|won\'?t) (?:\w+ ){0,3}(?:install|update|run) (?:\w+ ){0,2}(?:battleye|easy anti[ -]?cheat|launcher)|"
        r'(?:battleye|easy anti[ -]?cheat) (?:\w+ ){0,4}(?:install\w*|error\w*|prevent\w*|block\w*)|'
        r'(?:against|restrict\w*|ban\w*|kill\w*|remov\w*|block\w*|disabl\w*|no more) (?:\w+ ){0,3}mods?\b|'
        r'(?:against|restrict\w*|ban\w*|kill\w*|remov\w*|block\w*|disabl\w*) modding|'
        r'(?:allow|bring back) (?:\w+ ){0,4}mods?|(?:mods?|modding) (?:\w+ ){0,3}(?:banned|blocked|removed|restricted|disabled)|'
        r"(?:no|not|lack of|doesn\'?t|won\'?t) (?:\w+ ){0,3}(?:linux|steam deck|proton) (?:support|compatib\w*)|"
        r'(?:linux|steam deck|proton) (?:\w+ ){0,3}(?:unsupported|not supported|incompatible|blocked)|'
        r'(?:hostile|incompatible) (?:to|with) linux|(?:region|country|server) (?:\w+ ){0,3}(?:locked|restricted|unavailable)|'
        r'(?:forced|mandatory|required) (?:online|internet connection|account)|'
        r"(?:always|must be) online (?:to play|requirement)|(?:can\'?t|cannot) (?:\w+ ){0,2}play offline|"
        r'(?:ranked|competitive) (?:access|mode) (?:\w+ ){0,3}(?:locked|restricted|paywall)|'
        r'(?:locked|restricted) (?:\w+ ){0,3}(?:ranked|competitive|fpp|tpp)|'
        r'(?:only playable|only available) (?:\w+ ){0,4}(?:certain|specific) hours|'
        r'(?:hour|day|week|month)[ -]long ban|(?:ban\w*|suspend\w*) (?:\w+ ){0,3}(?:for leaving|for nothing|for reporting|for no reason)|'
        r'(?:ban\w*|suspend\w*) for \d+ (?:minutes?|hours?|days?|weeks?|months?)|'
        r"(?:can\'?t|cannot|unable to|not able to) (?:\w+ ){0,3}(?:use|install|play with) (?:\w+ ){0,3}mods?|"
        r'(?:allow|used to allow) (?:\w+ ){0,2}mods? (?:\w+ ){0,3}(?:but|anymore)|'
        r'(?:anti[ -]?cheat|eac|battleye) (?:\w+ ){0,4}(?:linux|proton|steam deck)|'
        r'(?:linux|proton|steam deck) (?:\w+ ){0,3}(?:compatibility|support) (?:\w+ ){0,2}(?:missing|broken|none)|'
        r"(?:can\'?t|cannot|unable to) (?:\w+ ){0,3}(?:verify|authenticate|link) (?:\w+ ){0,2}(?:account|phone|number|profile)|"
        r'(?:locked|restricted|only available|only playable) (?:\w+ ){0,4}(?:hours? (?:a|per) day|hours? during the day|certain hours|specific hours)|'
        r'(?:solo|duo|fpp|tpp) (?:\w+ ){0,4}(?:restricted|locked)'
        r')\b'
    ),
    'is_content_progression_complaint': (
        r'\b(?:'
        r'lack of (?:new |meaningful )?content|no (?:new |meaningful )?content|'
        r'(?:not enough|too little|need more) (?:new )?(?:content|maps|missions|game modes|longevity)|'
        r'(?:repetitive|boring|dry|stale|recycled|same old) (?:content|gameplay|replay loop|maps|missions|quests|modes|reward system|patrol system)|'
        r'(?:excessive|endless|pointless|too much|tedious) grind\w*|grind(?:ing)? (?:\w+ ){0,3}(?:hours|days|weeks|insane amounts)|'
        r'(?:slow|tedious|unrewarding|stalled) progression|(?:boring|empty|stale|untouched) (?:endgame|end game|late game)|'
        r'(?:endgame|end game|late game) (?:is |has been )?(?:boring|empty|stale|untouched)|'
        r"(?:lack of|little|no) replayability|(?:does not|doesn[’\']?t|not) have enough longevity|"
        r'(?:nothing|not much) (?:new )?to do|(?:copies|recycled versions) of (?:other |old )?maps|'
        r'(?:removed|missing) (?:\w+ ){0,2}(?:maps|missions|game modes)|grind(?:y|fest|wall)|'
        r'(?:too much|too many|a lot of|hours of|years of|endless|excessive|pointless|tedious) grind\w*|'
        r'(?:grind|grinding) (?:\w+ ){0,3}(?:to unlock|to level up|for gear|for rewards)|'
        r'(?:takes?|taking|spend\w*|spent) (?:\w+ ){0,4}(?:hours?|days?|weeks?|months?|years?) (?:\w+ ){0,3}(?:unlock|level up|rank up|progress|earn)\w*|'
        r'(?:slow|tedious|painful|impossible|hard) (?:level[ -]?up|leveling|levelling|progression|progress|unlock\w*)|'
        r'(?:progress|progression|reward\w*|leveling|levelling) (?:\w+ ){0,3}(?:too slow|stalled|unrewarding|takes forever|come so slow)|'
        r"(?:can\'?t|cannot|unable to) (?:\w+ ){0,3}(?:progress|level up|unlock) (?:\w+ ){0,2}(?:season|gear|items?|characters?|mode|ranked)|"
        r'(?:repeat\w*|same) (?:\w+ ){0,3}(?:missions?|quests?|maps?|content|routine|loop) (?:\w+ ){0,3}(?:over and over|again and again|dozens of times)|'
        r'(?:same|repetitive|repetetive|repetetive|repetative) (?:\w+ ){0,2}(?:bullshit|routine|loop|missions?|quests?|maps?|content)|'
        r'(?:too|to|very|extremely) repetitive|(?:gets?|became|becomes?) (?:\w+ ){0,3}boring (?:\w+ ){0,3}(?:quick\w*|fast|after)|'
        r'(?:boring|tedious) (?:gameplay loop|replay loop|missions?|quests?|routine)|'
        r'(?:nothing|little) (?:\w+ ){0,3}to unlock|(?:missing|cut|removed|deleted|recycled) (?:\w+ ){0,3}(?:content|maps?|missions?|quests?|modes?|features?)|'
        r'(?:content|maps?|missions?|quests?|modes?|features?) (?:\w+ ){0,3}(?:cut|removed|deleted|recycled)|'
        r'(?:no|lack of) (?:new|fresh|meaningful) (?:content|missions?|maps?|modes?|enemies)|'
        r'(?:copies|copy[ -]?paste\w*|reskin\w*) (?:\w+ ){0,3}(?:enemies|factions?|maps?|missions?|content)|'
        r'(?:same|recycled) (?:\w+ ){0,2}(?:every year|each year|every season)|'
        r'(?:same|repetitive) (?:experience|game) every year|(?:fpp|tpp|first[ -]person|solo|duo|ranked) (?:\w+ ){0,3}(?:mode|modes) (?:\w+ ){0,4}(?:removed|locked|restricted|only playable|deleted)|'
        r'(?:remov\w*|delet\w*|restrict\w*) (?:\w+ ){0,3}(?:fpp|tpp) (?:\w+ ){0,2}(?:modes?|solo|duo)|'
        r'(?:frequent|constant|too many|endless) wipes?|(?:wipes?|reset\w*) (?:\w+ ){0,3}(?:too often|every day|every week)|'
        r'(?:no|lack of|limited) (?:variety|longevity|replay value|replayability)|'
        r'(?:lack of|not enough) (?:\w+ ){0,3}(?:good|interesting|meaningful) content|'
        r'(?:grind|grinding)\s*[,!?.;]|(?:none|not) fun progression|(?:rewards?|progression) (?:\w+ ){0,3}(?:too little|too slow|sucks?|awful)|'
        r'(?:no|zero|never) (?:\w+ ){0,3}(?:rewarded|rewards?|progress)|(?:same|identical) (?:\w+ ){0,3}(?:experience|game|missions?) (?:\w+ ){0,2}(?:every year|every season)|'
        r'(?:too|to|so|very|extremely) repet(?:itive|etive|ative)|(?:same|repeated) (?:major orders?|heists?|quests?) (?:\w+ ){0,3}(?:over and over|again and again|after)|'
        r"(?:unskip\w*|can\'?t skip) (?:\w+ ){0,3}cutscenes?|cutscenes? (?:\w+ ){0,3}(?:unskip\w*|too long|boring)"
        r')\b'
    ),
}

def add_review_features(frame):
    # create additional review and player experience features so stakeholders can compare feedback across different player groups
    
    # Measure review length and identify English and edited reviews
    frame['review_word_count'] = frame['review'].str.split().str.len().astype('Int64')
    frame['is_english'] = frame['language'].eq('english').fillna(False)
    frame['is_edited'] = frame['updated_ts'] > frame['created_ts']
    
    # Convert playtime from minute to hours
    frame['recent_playtime_hours'] = (frame['recent_playtime_minutes'] / 60).astype('Float64')
    frame['lifetime_hours'] = (frame['lifetime_minutes'] / 60).astype('Float64')
    hours = frame['recent_playtime_hours']
    groups = pd.cut(hours.astype('float64'), bins=[0, 5, 20, 50, float('inf')],
                    right=False, labels=['>0–<5h', '5–<20h', '20–<50h', '50h+']).astype('string')
    
    #Distinguish players with no recent playtime from players wholse playtime info is missing
    frame['recent_playtime_group'] = groups.mask(hours.eq(0).fillna(False), '0h').fillna('Unknown')
    return frame


def add_complaint_features(frame):
    # categorize negative English reviews so recurring complaints can be measured and compared across games.
    # Each review can belong to multiple complain categories
    eligible = (frame['is_english'] & frame['voted_up'].eq(False)).fillna(False)
    # Normalize formatting without changing the stored review text.
    text = (frame['review'].fillna('').astype('string').str.normalize('NFKC').str.lower()
            .str.replace('’', "'", regex=False).str.replace('‘', "'", regex=False)
            .str.replace(r'[‐‑‒–—]', '-', regex=True)
            .str.replace(r'\[/?(?:h[1-6]|b|i|u|list|\*|quote|spoiler|code)\]', ' ', regex=True)
            .str.replace(r'\s+', ' ', regex=True))

    # Remove specific misleading phrases to reduce false positives while preserving the remaining text for classification
    performance_text = text.str.replace(r"\b(?:crash(?:es|ed|ing)? down|gameplay loop|grinding down to)\b", '', regex=True)
    gameplay_text = text.str.replace(r"\b(?:during gameplay|gameplay (?:can be|is|was) fun|balanced enemy faction)\b", '', regex=True)
    money_text = text.str.replace(
        r"\b(?:war[ -]?bond interface|(?:new )?warbonds? (?:you have )?unlocked|paid for (?:their|his|her) cheats?|make money (?:solo|in[ -]?game)|pay with your soul|couldn'?t pay me enough)\b", '', regex=True)
    # Do not mistake hacking a player's account for cheating in a match.
    cheat_text = text.str.replace(
        r"\b(?:(?:account|acc|profile) (?:\w+ ){0,4}(?:hacked|stolen)|(?:got|get|was|were|been) hacked|hack\w* (?:\w+ ){0,2}(?:account|acc|profile))\b", '', regex=True)
    # Helldivers uses bugs to refer to enemy insects. Keep other defect mentions.
    insect_text = text.str.replace(
        r"\b(?:bugs? with guns|bugs? (?:(?:are|is) )?(?:the )?(?:\w+ ){0,5}(?:enemy faction|faction)|"
        r"bugs? faction|(?:fight|kill|shoot|hunt)\w* (?:the )?bugs?|bots? (?:and|or|vs) bugs?|"
        r"bugs? (?:and|or|vs) bots?|bug (?:front|planet|mission|enemy|breach))\b", '', regex=True)
    bug_text = text.mask(frame['game'].eq('Helldivers 2'), insect_text)
    inputs = {'is_performance_complaint': performance_text, 'is_gameplay_complaint': gameplay_text,
              'is_monetization_complaint': money_text, 'is_cheating_complaint': cheat_text,
              'is_bug_complaint': bug_text}
    
    #evaluate each complaint pattern independenlty so a single review can contribute to multiple complaint categories
    for column, pattern in COMPLAINTS.items():
        frame[column] = eligible & inputs.get(column, text).str.contains(pattern, regex=True, na=False)

    # Anti-cheat can cause access or stability problems without any allegation of cheating.
    explicit = cheat_text.str.replace(r"\b(?:anti[ -]?cheats?|vac(?:net| live)?|battleye)\b", '', regex=True).str.contains(
        COMPLAINTS['is_cheating_complaint'], regex=True, na=False)
    frame['is_cheating_complaint'] &= explicit | ~(frame['is_performance_complaint'] | frame['is_account_access_complaint'])

    # A complaint about paid access to ranked mode can legitimately have two topics.
    paid_ranked = text.str.contains(r"\b(?:pay(?:ing)?|paid|spend\w*|charge\w*) (?:\w+ ){0,4}(?:for|to play|to access) ranked\b|\$\s*\d+ (?:to play|for) ranked\b", regex=True, na=False)
    frame['is_account_access_complaint'] |= eligible & paid_ranked
    frame['is_monetization_complaint'] |= eligible & paid_ranked

    any_match = frame[list(COMPLAINTS)].any(axis=1)
    frame['is_unclassified_complaint'] = eligible & ~any_match
    return frame


def read_new_rows(lake, previous, cutoff):
    # retrieve newly ingested Bronze records using the watermark so Silver doesn't need to reprocess the entire data lake
    if previous is None:
        files = lake.glob(f'{cfg.BRONZE_PREFIX}/load_date=*/load_hr=*/*.jsonl')
    else:
        files = [p for day in dates_between(previous, cutoff)
                 for p in lake.glob(f'{cfg.BRONZE_PREFIX}/load_date={day}/load_hr=*/*.jsonl')]
    #read each JSONL file and convert the individual lines into records
    rows = []
    for path in files:
        for line in lake.read(path).decode('utf-8').splitlines():
            row = json.loads(line)
            loaded = parse_ts(row['load_ts'])
            if (previous is None or loaded > previous) and loaded <= cutoff:
                rows.append(row)
    log.info('Read %s new Bronze rows', len(rows))
    return rows


def clean_reviews(rows):
    # Transform nested Steam reviews into a structured DataFrame
    # with consistent column names, data types, and derived features.
    # Exclude reviewer account IDs because they are not needed for analysis.
    raw = pd.json_normalize([row['raw_review'] for row in rows])
    out = pd.DataFrame(index=raw.index)
    # Retain game and review identifiers to associate records
    # with their respective games and support deduplication.
    out['app_id'] = pd.Series([row['app_id'] for row in rows], dtype='int64')
    out['game'] = out['app_id'].map(cfg.GAMES).astype('string')
    out['review_id'] = raw['recommendationid'].astype('string')
    out['load_ts'] = pd.to_datetime([row['load_ts'] for row in rows], utc=True)
    for source, target in [('timestamp_created', 'created_ts'), ('timestamp_updated', 'updated_ts'),
                           ('author.last_played', 'last_played_ts')]:
        values = pd.to_numeric(raw.get(source, pd.Series(index=raw.index, dtype='float64')), errors='coerce')
        out[target] = pd.to_datetime(values.where(values > 0), unit='s', utc=True)
    out['updated_ts'] = out['updated_ts'].fillna(out['created_ts'])
    for field in ('language', 'review'):
        out[field] = raw.get(field, pd.Series(index=raw.index, dtype='string')).astype('string')
    # Standardize numeric data types and replace invalid or negative
    # values with missing values to maintain data quality.
    for source, target in NUMERIC.items():
        values = pd.to_numeric(raw.get(source, pd.Series(index=raw.index, dtype='float64')), errors='coerce')
        out[target] = values.where(values >= 0).astype('Float64')
    for field in BOOLEAN:
        out[field] = raw.get(field, pd.Series(index=raw.index, dtype='boolean')).astype('boolean')
    # Invalid required fields should fail rather than quietly discard records and commit the watermark.
    required = ['review_id', 'created_ts', 'voted_up', 'game']
    if out[required].isna().any().any():
        raise ValueError('Missing or invalid required review fields')
    out['playtime_at_review_hours'] = (out['playtime_at_review_minutes'] / 60).astype('Float64')
    out['playtime_group'] = pd.cut(out['playtime_at_review_hours'].astype('float64'),
                                   bins=[0, 10, 50, 100, 500, float('inf')], right=False,
                                   labels=['0–<10h', '10–<50h', '50–<100h', '100–<500h', '500h+'])
    out['playtime_group'] = out['playtime_group'].astype('string').fillna('Unknown')
    out['review_date'] = out['created_ts'].dt.strftime('%Y-%m-%d')
    out['review_hr'] = out['created_ts'].dt.strftime('%H')
    out = add_review_features(out)
    return add_complaint_features(out)


def dedupe(frame):
    #Keep the most recent version of each game review so duplicate
    # records do not inflate Gold aggregations. Use ingestion time
    # to break ties when update timestamps are identical.
    return (frame.sort_values(['updated_ts', 'load_ts'], kind='stable')
            .drop_duplicates(['app_id', 'review_id'], keep='last').reset_index(drop=True))


def merge_partitions(lake, frame):
    # Merge only touched review-hour partitions, keeping other partitions unchanged.
    for (day, hour), incoming in frame.groupby(['review_date', 'review_hr']):
        path = f'{cfg.SILVER_PREFIX}/review_date={day}/review_hr={hour}/part-0.parquet'
        if lake.exists(path):
            incoming = pd.concat([lake.read_parquet(path), incoming], ignore_index=True)
        merged = dedupe(incoming)
        lake.write_parquet(path, merged)
        log.info('Wrote %s clean rows to %s', len(merged), path)


def process(lake, previous, cutoff=None):
    # Commit only after every affected Parquet partition has been successfully written.
    cutoff = cutoff or utc_now()
    rows = read_new_rows(lake, previous, cutoff)
    if rows:
        merge_partitions(lake, clean_reviews(rows))
        # Use the latest actually processed load timestamp rather than wall time.
        write_watermark(lake, cfg.SILVER_WATERMARK, max(parse_ts(r['load_ts']) for r in rows))
    return len(rows)
