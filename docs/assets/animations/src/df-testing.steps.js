Anim.run({interval:4200,steps:[
{
"cap": "<b>You expect three rows.</b> Your transform is a pure function: DataFrame in, DataFrame out. That makes it testable.",
"on": [
"exp"
],
"hl": [
"exp"
]
},
{
"cap": "<b>Spark returns the same rows in a different order</b>, and floating-point maths left a tiny difference.",
"on": [
"act"
],
"hl": [
"act"
]
},
{
"cap": "<b>Comparing collected lists fails</b> even though the data is right. Spark never promises row order without ORDER BY.",
"on": [
"bad"
],
"hl": [
"bad"
]
},
{
"cap": "<b>assertDataFrameEqual</b> ignores row order by default and accepts a tolerance for floats. The test now checks what matters.",
"on": [
"good"
],
"hl": [
"good"
]
},
{
"cap": "<b>assertSchemaEqual</b> catches schema drift, such as an int column turning into a long.",
"on": [
"sch"
],
"hl": [
"sch"
]
},
{
"cap": "<b>Put tests at the right level.</b> Most tests are small unit tests; a few integration tests run the deployed job against test data.",
"on": [
"pyr"
],
"hl": [
"pyr"
]
}
]});
