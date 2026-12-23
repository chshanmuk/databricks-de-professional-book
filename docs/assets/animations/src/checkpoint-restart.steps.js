Anim.run({interval:4200,steps:[
{
"cap": "<b>The checkpoint</b> is a folder that records the query's progress: planned offsets, committed batches, state and the query id.",
"on": [
"ko",
"kc",
"ks",
"km",
"ck"
],
"hl": [
"ck"
]
},
{
"cap": "<b>Before batch 7 runs</b>, Spark writes <code>offsets/7</code>: exactly which source offsets this batch covers. This is the write-ahead log.",
"on": [
"src"
],
"hl": [
"ko",
"src"
]
},
{
"cap": "<b>The batch runs</b> and the Delta sink writes the result in a commit tagged with the query id and batch id.",
"on": [
"proc",
"sink"
],
"hl": [
"proc",
"sink"
]
},
{
"cap": "<b>Crash!</b> The data was written but <code>commits/7</code> was not.",
"on": [
"crash"
],
"hl": [
"crash"
]
},
{
"cap": "<b>On restart</b> Spark finds <code>offsets/7</code> without a commit and re-runs batch 7 over exactly the same offsets.",
"on": [
"re"
],
"hl": [
"re",
"ko"
]
},
{
"cap": "<b>The Delta sink is idempotent:</b> it sees that transaction (query, 7) is already in the log and skips the duplicate write. End to end, exactly once.",
"on": [
"idem"
],
"hl": [
"idem",
"kc"
]
},
{
"cap": "<b>Know which changes need a new checkpoint.</b> Stateless edits are fine; changing stateful operations breaks compatibility with the stored state.",
"on": [
"rules"
],
"hl": [
"rules"
]
}
]});
