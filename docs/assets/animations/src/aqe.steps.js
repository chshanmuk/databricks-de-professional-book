Anim.run({interval:4200,steps:[
{
"cap": "<b>Before AQE:</b> a fixed 200 shuffle partitions. After a selective filter most are tiny and two are big.",
"on": [],
"hl": [
"b0",
"b6"
]
},
{
"cap": "<b>Runtime statistics.</b> AQE re-plans after each stage, using the actual sizes it just measured.",
"on": [
"cfg"
],
"hl": [
"cfg"
]
},
{
"cap": "<b>Coalesce.</b> Many tiny partitions are merged into a few right-sized tasks, so there are no thousands of 1-second tasks.",
"on": [
"m1"
],
"hl": [
"m1",
"b1",
"b2",
"b3",
"b4",
"b5",
"b7"
]
},
{
"cap": "<b>Switch join strategy.</b> If one side turns out small, AQE converts a sort-merge join to a broadcast hash join.",
"on": [
"m2"
],
"hl": [
"m2"
]
},
{
"cap": "<b>Split skewed partitions.</b> A partition much bigger than the median is split into several tasks so one task doesn't run for an hour.",
"on": [
"m3"
],
"hl": [
"m3",
"b0",
"b6"
]
}
]});
