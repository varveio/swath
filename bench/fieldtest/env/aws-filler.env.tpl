# The filler of target aws: it writes the corpus bucket; only the owner runs it
# (docs/internals/fieldtest.md). References, not values; the 1Password CLI
# resolves them for one command:
#   op run --env-file bench/fieldtest/env/aws-filler.env.tpl -- just fieldtest-fill aws
SWATH_FIELDTEST_TARGET=aws
SWATH_FIELDTEST_ROLE=filler
SWATH_FIELDTEST_ACCOUNT=op://swath-stores-write/aws/account
AWS_ACCESS_KEY_ID=op://swath-stores-write/aws/access-key-id
AWS_SECRET_ACCESS_KEY=op://swath-stores-write/aws/secret-access-key
