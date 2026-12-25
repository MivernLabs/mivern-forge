"""Names in the on-disk workspace shared by its readers and writers."""

CONTROL_DB = "control.sqlite"
RELEASES = "releases"
# Every step name matches this pattern too.
RUN_ID = r"[A-Za-z0-9][A-Za-z0-9._-]*"
