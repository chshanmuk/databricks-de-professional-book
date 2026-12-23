Anim.run({interval:4200,steps:[
{
"cap": "<b>A large file</b> holds a million rows. You delete one of them.",
"on": [
"f",
"rows"
],
"hl": [
"f"
]
},
{
"cap": "<b>Copy-on-write</b> must rewrite the other 999,999 rows into a new file, because Parquet files can't be edited.",
"on": [
"cow"
],
"hl": [
"cow"
]
},
{
"cap": "<b>With deletion vectors</b>, Delta writes a small bitmap saying which rows are gone and keeps the original file.",
"on": [
"dv"
],
"dim": [
"cow"
],
"hl": [
"dv"
]
},
{
"cap": "<b>Readers</b> apply the bitmap as they scan, so the deleted row never appears (merge-on-read).",
"on": [
"read"
],
"hl": [
"read"
]
},
{
"cap": "<b>Updates and merges</b> use the same trick: mark the old version deleted and write only the new rows.",
"on": [
"upd"
],
"hl": [
"upd"
]
},
{
"cap": "<b>Compaction</b> eventually rewrites the files without the marked rows. For privacy deletes, purge, then VACUUM.",
"on": [
"purge",
"tp"
],
"hl": [
"purge"
]
},
{
"cap": "<b>Turn it on</b> with a table property; most new tables have it already.",
"on": [
"en"
],
"hl": [
"en"
]
}
]});
