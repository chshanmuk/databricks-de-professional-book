Anim.run({interval:4200,steps:[
{
"cap": "<b>The provider</b> owns tables, views and volumes in Unity Catalog.",
"on": [
"t1",
"t2",
"t3",
"pv"
],
"hl": [
"pv"
]
},
{
"cap": "<b>A share</b> is a named collection of those assets. Add a table <code>WITH HISTORY</code> if recipients need time travel, CDF or streaming.",
"on": [
"sh",
"a1"
],
"hl": [
"sh"
]
},
{
"cap": "<b>A recipient</b> represents the consumer. Databricks recipients are identified by their metastore's sharing identifier; then you grant the share to the recipient.",
"on": [
"rc",
"a2"
],
"hl": [
"rc"
]
},
{
"cap": "<b>The recipient mounts the share as a catalog</b> and queries it like any other catalog.",
"on": [
"rv",
"cat",
"a3"
],
"hl": [
"cat"
]
},
{
"cap": "<b>No copy.</b> Queries read the provider's current data directly, so recipients always see the latest version.",
"on": [
"rd"
],
"hl": [
"rd"
]
},
{
"cap": "<b>Open sharing</b> reaches tools outside Databricks with a credential file and the open protocol.",
"on": [
"open"
],
"hl": [
"open"
]
},
{
"cap": "<b>Remember these limits and options</b>; most sharing questions test one of them.",
"on": [
"facts"
],
"hl": [
"facts"
]
}
]});
