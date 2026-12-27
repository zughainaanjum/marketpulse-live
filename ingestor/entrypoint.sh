#!/bin/sh
# cron can't see docker env variables (like the api key),
# so save them to a file and load it before each run
export -p > /app/env.sh

# run every minute, output goes to docker logs
echo "* * * * * . /app/env.sh; cd /app && python ingest.py >> /proc/1/fd/1 2>&1" > /etc/crontabs/root

# run once now so we don't wait for the first minute
python /app/ingest.py

# start cron and keep the container running
exec crond -f -l 8
