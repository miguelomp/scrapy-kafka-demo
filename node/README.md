# On production

## step 1: set up vpn
## step 2: set up scrapyd
## step 3: set up scrapy-deploy
## step 4: set up gitea runner
    - GITEA_RUNNER_NAME should be unique
    - GITEA_RUNNER_LABELS should be partially unique, for example: scrapyd-1,ubuntu-latest:docker://docker.gitea.com/runner-images:ubuntu-latest
      the second label must be constant, so if you have 2 nodes:

      node 1 -> scrapyd-1,ubuntu-latest:docker://docker.gitea.com/runner-images:ubuntu-latest
      node 2 -> scrapyd-2,ubuntu-latest:docker://docker.gitea.com/runner-images:ubuntu-latest