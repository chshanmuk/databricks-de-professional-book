Anim.run({interval:4200,steps:[
{
"cap": "<b>Transformations are lazy.</b> <code>read</code>, <code>groupBy</code> and <code>count</code> only describe work. Nothing has run yet.",
"on": [
"code"
],
"hl": [
"code"
]
},
{
"cap": "<b>An action</b> (<code>collect</code>) makes the <b>driver</b> turn the code into a logical plan, optimize it with Catalyst, and pick a physical plan.",
"on": [
"drv",
"plan"
],
"hl": [
"plan"
]
},
{
"cap": "<b>One action = one job.</b> The scheduler cuts the plan into <b>stages</b> wherever data must move between machines (a shuffle).",
"on": [
"jobT",
"st1",
"st2",
"shuf"
],
"dim": [
"st2",
"shuf"
]
},
{
"cap": "<b>Stage 1</b> runs one <b>task per input partition</b>, 4 here, in parallel on executor cores. Each task counts its own rows per country (partial aggregation).",
"on": [
"t1",
"t2",
"t3",
"t4",
"pp"
],
"hl": [
"st1"
]
},
{
"cap": "<b>Shuffle.</b> Stage 1 tasks write their partial counts by key to local disk. Stage 2 tasks fetch the rows for their keys. The number of reduce tasks comes from <code>spark.sql.shuffle.partitions</code>, which AQE can coalesce.",
"undim": [
"st2",
"shuf"
],
"on": [
"u1",
"u2"
],
"hl": [
"shuf",
"st2"
]
},
{
"cap": "<b>Results return to the driver.</b> Fine for a small count; <code>collect()</code> on a big table pulls everything into driver memory and fails. Prefer writing to a table or <code>limit</code>/<code>display</code>.",
"on": [
"res",
"back"
],
"hl": [
"res"
]
},
{
"cap": "<b>Read the Spark UI with this model.</b> Jobs → stages → tasks. A slow stage with one long task means skew; many tiny tasks means too many partitions.",
"on": [
"rule"
],
"hl": [
"rule"
]
}
]});
