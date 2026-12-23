Anim.run({interval:4200,steps:[
{
"cap": "<b>A deletion request arrives.</b> You must remove one customer's data everywhere it lives.",
"on": [
"req"
],
"hl": [
"req"
]
},
{
"cap": "<b>Find every copy</b> using lineage and PII tags, including bronze, which is append-only by design.",
"on": [
"map"
],
"hl": [
"map"
]
},
{
"cap": "<b>Delete the rows</b> in every table and refresh or re-derive the aggregates.",
"on": [
"del"
],
"hl": [
"del"
]
},
{
"cap": "<b>Not done yet.</b> Deletion vectors only mark rows, and time travel can still read old versions.",
"on": [
"dv"
],
"hl": [
"dv"
]
},
{
"cap": "<b>Purge</b> rewrites the files without the deleted rows.",
"on": [
"purge"
],
"hl": [
"purge"
]
},
{
"cap": "<b>VACUUM</b> after the retention period removes the old files from storage. Now the data is truly gone.",
"on": [
"vac"
],
"hl": [
"vac"
]
},
{
"cap": "<b>Streams break on deletes</b> in a source table. Plan for it: <code>skipChangeCommits</code> or propagate deletes with CDF.",
"on": [
"stream"
],
"hl": [
"stream"
]
},
{
"cap": "<b>Design for erasure</b> so a request touches as few tables as possible.",
"on": [
"pseudo"
],
"hl": [
"pseudo"
]
}
]});
