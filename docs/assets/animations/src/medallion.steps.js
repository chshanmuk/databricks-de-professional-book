Anim.run({interval:4200,steps:[
{
"cap": "<b>Files land</b> in cloud storage or a volume. Two order files arrive; one has a duplicate record and one has a bad amount.",
"on": [
"src",
"files"
],
"hl": [
"files"
]
},
{
"cap": "<b>Bronze</b> stores records exactly as received, append-only, with ingestion metadata. Nothing is fixed here, so the duplicate and the bad row are kept.",
"on": [
"tb",
"n1",
"hb"
],
"hl": [
"hb",
"tb"
]
},
{
"cap": "<b>Silver</b> casts types, removes the duplicate and enforces quality rules. The bad row goes to a quarantine table instead of breaking the load.",
"on": [
"ts",
"q",
"n2",
"hs"
],
"hl": [
"hs",
"ts",
"q"
]
},
{
"cap": "<b>Gold</b> holds business-level aggregates: revenue per day = 20 + 35 = 55. Dashboards read gold, not bronze.",
"on": [
"tg",
"n3",
"hg"
],
"hl": [
"hg",
"tg"
]
},
{
"cap": "<b>Why layers?</b> Each layer has one job, and bronze is a replayable source. If a silver rule was wrong, fix it and reprocess from bronze.",
"on": [
"who"
],
"hl": [
"n1"
]
}
]});
