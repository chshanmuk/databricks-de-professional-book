Anim.run({interval:4200,steps:[
{
"cap": "<b>Two streams.</b> We want each impression joined with a click on the same ad within one hour.",
"on": [
"si",
"sc"
],
"hl": [
"si",
"sc"
]
},
{
"cap": "<b>Impressions arrive first.</b> Nothing can match yet, so Spark keeps them in the <b>state store</b>.",
"on": [
"st",
"ia",
"ib"
],
"hl": [
"ia",
"ib"
]
},
{
"cap": "<b>A click for ad A arrives.</b> It matches the buffered impression and a joined row is emitted. A stays in state, because more clicks could still match.",
"on": [
"ca",
"j",
"out",
"o1"
],
"hl": [
"ca",
"o1"
]
},
{
"cap": "<b>The danger:</b> without a watermark and a time bound in the join condition, Spark can never prove an impression is finished, so state grows forever.",
"on": [
"grow"
],
"hl": [
"grow"
]
},
{
"cap": "<b>Watermarks plus a time-range condition</b> let Spark compute when a row can no longer match and drop it from state.",
"on": [
"cond"
],
"off": [
"grow"
],
"hl": [
"cond"
]
},
{
"cap": "Event time moves on and the watermark passes 11:05 + the allowed delay. A's and B's one-hour windows are over, so they leave state. C (11:30) stays.",
"text": {
"wm": "watermark: 11:20"
},
"dim": [
"ia",
"ib"
],
"hl": [
"ic"
],
"on": [
"ic"
]
},
{
"cap": "<b>Left outer join:</b> B never got a click, so its row with NULL is emitted only <i>after</i> the watermark proves no click can still come. Outer results are delayed by design.",
"on": [
"o2"
],
"off": [
"ia",
"ib"
],
"hl": [
"o2"
]
}
]});
