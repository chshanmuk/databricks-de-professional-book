Anim.run({interval:4200,steps:[
{
"cap": "<b>Auto Loader</b> incrementally ingests files. It remembers which files it has processed in the stream's checkpoint, so each file is loaded once.",
"on": [
"al"
],
"hl": [
"al"
]
},
{
"cap": "<b>COPY INTO</b> is a SQL command. Running it again skips files already loaded into that table, so it is safe to retry.",
"on": [
"ci"
],
"hl": [
"ci"
]
},
{
"cap": "<b>Message buses</b> are read as streams. Progress is tracked as offsets per partition in the checkpoint; <code>startingOffsets</code> is ignored once a checkpoint exists.",
"on": [
"kf"
],
"hl": [
"kf"
]
},
{
"cap": "<b>Lakeflow Connect</b> provides managed, incremental connectors for applications and databases, including change data capture.",
"on": [
"lc"
],
"hl": [
"lc"
]
},
{
"cap": "<b>Push-based ingestion</b> lets producers write directly into tables when there is no file drop or bus.",
"on": [
"zb"
],
"hl": [
"zb"
]
},
{
"cap": "<b>Exam questions describe the source.</b> Match the source and volume to the tool.",
"on": [
"q"
],
"hl": [
"q"
]
}
]});
