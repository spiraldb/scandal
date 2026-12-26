# Query binding and the two shape budgets

[The shape design and measurements](../shape.md) hold the comparison. The input is
`48be01bb` on `ngates/sn-program`, with the SF30 prefix and Hits file specified there.
Use Ohm 1.100.0-18 with defaults disabled for the release example, LTO off and 16 units.
Count only the concrete frontier call, including its callees. Keep the one-time bind
separate. Compare on visited regions and on group seven, since the file and mixed
group are different populations.

The input already binds the grouped kernel and direct pack, and defers rank until
a concat is found. The remaining questions are how much query work repeats on
resume and whether a concat has a usable internal end at all.
