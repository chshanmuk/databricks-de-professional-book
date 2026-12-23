Anim.run({interval:4200,steps:[
{
"cap": "<b>The run failed.</b> The message says a task failed 4 times and the executor was killed for using too much memory.",
"on": [
"err"
],
"hl": [
"err"
]
},
{
"cap": "<b>Stages tab:</b> almost every task finished fast; one task ran for 14 minutes. One slow task means skew.",
"on": [
"s1"
],
"hl": [
"s1"
]
},
{
"cap": "<b>Task metrics</b> confirm it: one task read 9.8 GB of shuffle data while the median read 40 MB, and it spilled.",
"on": [
"s2"
],
"hl": [
"s2"
]
},
{
"cap": "<b>The query plan</b> shows which operation: a sort-merge join on a key that is NULL for a third of the rows.",
"on": [
"s3"
],
"hl": [
"s3"
]
},
{
"cap": "<b>Diagnosis</b> in one sentence links symptom, cause and the operation.",
"on": [
"dx"
],
"hl": [
"dx"
]
},
{
"cap": "<b>Fix the cause:</b> NULL keys can't match in an inner join, so filter them first.",
"on": [
"f1"
],
"hl": [
"f1"
]
},
{
"cap": "<b>Or spread the load</b> with AQE skew handling, salting or a broadcast join.",
"on": [
"f2"
],
"hl": [
"f2"
]
},
{
"cap": "<b>The exam's trap answer</b> is a bigger cluster. It doesn't split the one huge partition.",
"on": [
"f3"
],
"hl": [
"f3"
]
}
]});
