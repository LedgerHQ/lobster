Lobster

## How to quickly run a script within Docker ?

```
> docker build -f Dockerfile-script-runner .
...
Successfully built 9d19e413ff16

> docker run --network=host -v /home/jprudent/projects/lobster/bin/mev-proxy.sc.env:/config/dynamic/script.env -v /home/jprudent/projects/lobster/bin/mev-proxy.sc:/app/mev-proxy.sc 9d19e413ff16 /app/mev-proxy.sc
```