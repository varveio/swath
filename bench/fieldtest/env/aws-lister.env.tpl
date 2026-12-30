# The lister of target aws: it lists the corpus bucket and nothing else
# (docs/internals/fieldtest.md). References, not values; the 1Password CLI
# resolves them for one command:
#   op run --env-file bench/fieldtest/env/aws-lister.env.tpl -- just fieldtest-check aws
SWATH_FIELDTEST_TARGET=aws
SWATH_FIELDTEST_ROLE=lister
SWATH_FIELDTEST_ACCOUNT=op://swath-stores-read/aws/account
AWS_ACCESS_KEY_ID=op://swath-stores-read/aws/access-key-id
AWS_SECRET_ACCESS_KEY=op://swath-stores-read/aws/secret-access-key
