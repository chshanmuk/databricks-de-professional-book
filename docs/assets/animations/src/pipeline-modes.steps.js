Anim.run({interval:4200,steps:[
{
"cap": "<b>A pipeline is a graph of datasets.</b> You declare tables; the pipeline works out the order and the incremental processing.",
"on": [
"f",
"b",
"s",
"g"
],
"hl": [
"b",
"s",
"g"
]
},
{
"cap": "<b>Triggered</b> runs an <i>update</i> that processes all new data, then shuts compute down. Schedule it with a job.",
"on": [
"trig"
],
"hl": [
"trig"
]
},
{
"cap": "<b>Continuous</b> keeps compute running and processes data as it arrives. Use it only when the business needs low latency.",
"on": [
"cont"
],
"hl": [
"cont"
]
},
{
"cap": "<b>Development mode</b> keeps compute warm and turns off retries, so you see your mistakes quickly.",
"on": [
"dev"
],
"hl": [
"dev"
]
},
{
"cap": "<b>Production mode</b> retries recoverable errors and restarts compute. Pair production mode with a triggered schedule for most batch work.",
"on": [
"prod"
],
"hl": [
"prod"
]
},
{
"cap": "<b>Validate</b> catches bad references and schema problems without processing data. Use it in CI.",
"on": [
"val"
],
"hl": [
"val"
]
},
{
"cap": "<b>Full refresh</b> is the dangerous button: streaming tables replay from the start of the source. If retention deleted old files or Kafka offsets, that history is lost.",
"on": [
"fr"
],
"hl": [
"fr"
]
}
]});
