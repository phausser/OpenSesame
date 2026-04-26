FROM clojure:temurin-21-tools-deps

WORKDIR /app

RUN apt-get update \
    && apt-get install -y --no-install-recommends curl \
    && rm -rf /var/lib/apt/lists/*

COPY deps.edn ./
RUN clojure -P -M:run

COPY resources ./resources
COPY src ./src

EXPOSE 3000

CMD ["clojure", "-M:run"]
