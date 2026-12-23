Anim.run({interval:4200,steps:[
{
"cap": "<b>Each task gets a share</b> of executor memory for sorts, aggregations and joins.",
"on": [
"ex",
"um"
],
"hl": [
"um"
]
},
{
"cap": "<b>A 300 MB shuffle partition</b> needs more memory than the task has.",
"on": [
"data"
],
"hl": [
"data"
],
"text": {
"sz": "partition: 300 MB → too big"
}
},
{
"cap": "<b>Spill.</b> Spark writes sorted chunks to local disk and merges them later. It works, but disk is much slower than memory.",
"on": [
"disk"
],
"move": {
"data": [
0,
190
]
},
"hl": [
"disk"
]
},
{
"cap": "<b>How you see it:</b> Spill (memory) and Spill (disk) in the stage's task metrics, often with long task times.",
"on": [
"ui"
],
"hl": [
"ui"
]
},
{
"cap": "<b>Fixes,</b> starting with the cheapest: smaller partitions, fix skew, read less, then bigger memory per core.",
"on": [
"fix"
],
"hl": [
"fix"
]
},
{
"cap": "<b>Spill vs OOM:</b> spill slows a job down; out-of-memory errors kill tasks or the driver.",
"on": [
"nb"
],
"hl": [
"nb"
]
}
]});
