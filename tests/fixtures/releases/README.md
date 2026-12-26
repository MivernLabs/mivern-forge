# Stored release

Forge at commit `892df2d` made this release from the run `second` of the pipeline in
`tests/test_release.py`. Its record has no `carried` field, because that commit did not know one.
The test in `tests/test_carry_reports.py` checks that the release still opens and keeps its ID. Do
not make the files again with a later Forge.
