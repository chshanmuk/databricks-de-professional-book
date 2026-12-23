Anim.run({interval:4200,steps:[
{
"cap": "<b>Each commit is a version.</b> Old versions stay readable because their data files are still on disk.",
"on": [
"v0",
"v1",
"v2",
"v3",
"v4"
],
"hl": [
"v0",
"v1",
"v2",
"v3",
"v4"
]
},
{
"cap": "<b>Removed files are tombstoned, not deleted.</b> An UPDATE on Dec 18 replaced v2's files, but they remain in storage.",
"on": [
"files"
],
"hl": [
"files"
]
},
{
"cap": "<b>Time travel</b> to Dec 12 reads v2's files. It works as long as those files exist.",
"on": [
"tt"
],
"hl": [
"tt",
"v2"
]
},
{
"cap": "<b>VACUUM</b> deletes files that no current version references and that were removed more than the retention period ago (7 days by default).",
"on": [
"vac"
],
"hl": [
"vac"
]
},
{
"cap": "<b>Run on Dec 23:</b> files removed before Dec 16 are gone, so version 2 can no longer be read.",
"on": [
"cut"
],
"dim": [
"v0",
"v1",
"v2"
],
"hl": [
"cut"
]
},
{
"cap": "<b>Retention settings</b> decide how far back you can go. Lowering them below 7 days needs a safety check override and can break running readers.",
"on": [
"keep"
],
"hl": [
"keep"
]
}
]});
