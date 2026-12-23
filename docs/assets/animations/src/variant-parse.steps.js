Anim.run({interval:4200,steps:[
{
"cap": "<b>Semi-structured events</b> arrive as JSON with nested objects and arrays, and new fields appear over time.",
"on": [
"raw"
],
"hl": [
"raw"
]
},
{
"cap": "<b>parse_json</b> turns the string into a VARIANT value: a binary format Spark can navigate without re-parsing text.",
"on": [
"pj"
],
"hl": [
"pj"
]
},
{
"cap": "<b>Path syntax</b> <code>v:device.os</code> walks into the value; <code>::string</code> casts the result.",
"on": [
"p1"
],
"hl": [
"p1"
]
},
{
"cap": "<b>Arrays are zero-based</b>: <code>events[1]</code> is the second element.",
"on": [
"p2"
],
"hl": [
"p2"
]
},
{
"cap": "<b>Missing paths return NULL</b> instead of failing, which is why VARIANT tolerates schema drift.",
"on": [
"p3"
],
"hl": [
"p3"
]
},
{
"cap": "<b>variant_explode</b> turns an array into rows, one per element, so you can aggregate events.",
"on": [
"ex",
"res"
],
"hl": [
"ex",
"res"
]
},
{
"cap": "<b>When to choose which type</b>: the exam often asks which representation balances flexibility and performance.",
"on": [
"vs"
],
"hl": [
"vs"
]
}
]});
