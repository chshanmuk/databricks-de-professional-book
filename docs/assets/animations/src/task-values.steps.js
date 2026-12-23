Anim.run({interval:4200,steps:[
{
"cap": "<b>Job parameters</b> are set once per run and are visible to every task. Dynamic value references like <code>{{job.start_time.iso_date}}</code> are filled in at run time.",
"on": [
"t1",
"t2",
"t3",
"t4",
"t5",
"e3",
"e4",
"p"
],
"hl": [
"p"
]
},
{
"cap": "<b>ingest</b> loads the day's data. Tasks run in dependency order.",
"on": [],
"hl": [
"t1"
]
},
{
"cap": "<b>check_rows</b> counts the rows and <b>sets a task value</b> with <code>dbutils.jobs.taskValues.set</code>.",
"on": [
"c1",
"v"
],
"hl": [
"t2",
"c1"
]
},
{
"cap": "<b>The if/else task</b> reads the value through a reference: <code>{{tasks.check_rows.values.row_count}}</code>. 1,284 &gt; 0, so the true branch runs.",
"on": [
"c2"
],
"hl": [
"t3",
"c2",
"t4"
],
"dim": [
"t5"
]
},
{
"cap": "<b>Downstream tasks</b> can read the value with <code>taskValues.get</code> or receive it as a parameter.",
"on": [
"c3"
],
"hl": [
"c3"
]
},
{
"cap": "<b>Keep values small.</b> They carry decisions and counts. Data itself moves through tables.",
"on": [
"lim"
],
"hl": [
"lim"
]
}
]});
