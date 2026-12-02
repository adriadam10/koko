# Image for the local-patches branch: the official koko image with only the
# koko binary rebuilt from this branch. Everything else (guacd, usql, kubectl,
# resources) comes from the release image, so the patches stay small.
#
# KOKO_BASE is the koko-base image of the release's own Dockerfile; when
# rebasing onto a new release, take it from `git show <tag>:Dockerfile` and
# update .github/patched/JMS_VERSION.

ARG KOKO_BASE=jumpserver/koko-base:20261116_080019
ARG JMS_VERSION

FROM ${KOKO_BASE} AS build
ARG JMS_VERSION
ARG GIT_SHA=unknown
WORKDIR /src
COPY . .
RUN CGO_ENABLED=1 go build -trimpath \
    -ldflags "-w -s -X 'main.Version=${JMS_VERSION}-patched' -X 'main.Githash=${GIT_SHA}'" \
    -o /out/koko ./cmd/koko/

FROM jumpserver/koko:${JMS_VERSION}-ce
COPY --from=build /out/koko /opt/koko/koko
