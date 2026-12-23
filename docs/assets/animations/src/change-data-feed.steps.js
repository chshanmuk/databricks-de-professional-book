Anim.run({interval:4200,steps:[
{
"cap": "<b>Turn on the change data feed</b> on the table you want to read changes from.",
"on": [
"en"
],
"hl": [
"en"
]
},
{
"cap": "<b>An insert</b> at version 5 appears as one <code>insert</code> row.",
"on": [
"c1",
"feed"
],
"hl": [
"c1"
]
},
{
"cap": "<b>An update</b> produces two rows: the old values (<code>update_preimage</code>) and the new ones (<code>update_postimage</code>).",
"on": [
"c2"
],
"hl": [
"c2"
]
},
{
"cap": "<b>A delete</b> produces a <code>delete</code> row with the last values.",
"on": [
"c3"
],
"hl": [
"c3",
"feed"
]
},
{
"cap": "<b>Read it</b> in batch with <code>table_changes</code> or as a stream with <code>readChangeFeed</code>.",
"on": [
"rd"
],
"hl": [
"rd"
]
},
{
"cap": "<b>Use it</b> to update downstream tables incrementally instead of recomputing everything.",
"on": [
"use"
],
"hl": [
"use"
]
},
{
"cap": "<b>Limits to remember</b>, and the difference between CDF and AUTO CDC.",
"on": [
"nb"
],
"hl": [
"nb"
]
}
]});
