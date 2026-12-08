# Elastic 官方服务器；IK 插件由 INFINI Labs 提供，版本与 ES 一致。
ARG ES_BASE_IMAGE=docker.elastic.co/elasticsearch/elasticsearch:9.5.6@sha256:79b4f1de4c15e6eca824723086a51e5934406d614d410cc11be77748cafac537
FROM ${ES_BASE_IMAGE}

RUN bin/elasticsearch-plugin install --batch \
    https://release.infinilabs.com/analysis-ik/stable/elasticsearch-analysis-ik-9.5.6.zip
