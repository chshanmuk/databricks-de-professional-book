Anim.run({interval:4200,steps:[
{
"cap": "<b>The Unity Catalog hierarchy:</b> catalog → schema → table → column. Tags can sit at every level.",
"on": [
"cat",
"sch",
"tbl",
"col"
],
"hl": [
"cat"
]
},
{
"cap": "<b>Tag a catalog</b> to describe the environment or owner of everything inside it.",
"on": [
"t1"
],
"hl": [
"t1",
"cat"
]
},
{
"cap": "<b>Governed tags</b> restrict who can apply a tag and which values are allowed, so tags stay trustworthy.",
"on": [
"gov"
],
"hl": [
"gov"
]
},
{
"cap": "<b>Comments</b> describe what a table or column means. They power search and documentation.",
"on": [
"t2"
],
"hl": [
"t2",
"tbl"
]
},
{
"cap": "<b>Tag sensitive columns</b>, for example <code>pii = email</code>.",
"on": [
"t3"
],
"hl": [
"t3",
"col"
]
},
{
"cap": "<b>Find them later</b> through information_schema tag views.",
"on": [
"find"
],
"hl": [
"find"
]
},
{
"cap": "<b>Tags do real work:</b> ABAC policies can mask or filter based on tags, so new tagged columns are protected automatically.",
"on": [
"use"
],
"hl": [
"use"
]
}
]});
