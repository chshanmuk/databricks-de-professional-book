Anim.run({interval:4200,steps:[
{
"cap": "<b>Question:</b> which jobs cost the most in the last 30 days? System tables answer it with SQL.",
"on": [
"q"
],
"hl": [
"q"
]
},
{
"cap": "<b>billing.usage</b> records DBUs by SKU and carries the job id in <code>usage_metadata</code>.",
"on": [
"u"
],
"hl": [
"u"
]
},
{
"cap": "<b>billing.list_prices</b> turns DBUs into list price. Join on SKU and the time the price was valid.",
"on": [
"p"
],
"hl": [
"p"
]
},
{
"cap": "<b>lakeflow.jobs</b> gives readable names. It keeps history, so take the latest row per job in production queries.",
"on": [
"j"
],
"hl": [
"j"
]
},
{
"cap": "<b>The result</b> ranks jobs by cost. One hourly job stands out.",
"on": [
"r"
],
"hl": [
"r"
]
},
{
"cap": "<b>Drill in</b> with run and task timelines and compute tables to find out why it costs so much.",
"on": [
"why"
],
"hl": [
"why"
]
},
{
"cap": "<b>Know the map</b> of system tables; questions name a need and you name the table.",
"on": [
"other"
],
"hl": [
"other"
]
}
]});
