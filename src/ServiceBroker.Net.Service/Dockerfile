# syntax=docker/dockerfile:1

ARG BUILDPLATFORM=linux/amd64
FROM --platform=$BUILDPLATFORM mcr.microsoft.com/dotnet/sdk:10.0 AS build
WORKDIR /src

COPY .editorconfig global.json Directory.Build.props Directory.Packages.props ./
COPY src/ServiceBroker.Net.Abstractions/ServiceBroker.Net.Abstractions.csproj src/ServiceBroker.Net.Abstractions/
COPY src/ServiceBroker.Net.Service/ServiceBroker.Net.Service.csproj src/ServiceBroker.Net.Service/

RUN dotnet restore src/ServiceBroker.Net.Service/ServiceBroker.Net.Service.csproj

COPY protos/ protos/
COPY src/ServiceBroker.Net.Abstractions/ src/ServiceBroker.Net.Abstractions/
COPY src/ServiceBroker.Net.Service/ src/ServiceBroker.Net.Service/

ARG SERVICE_VERSION=""
RUN if [ -n "$SERVICE_VERSION" ]; then \
      dotnet publish src/ServiceBroker.Net.Service/ServiceBroker.Net.Service.csproj \
        -c Release \
        -o /app/publish \
        --no-restore \
        -p:MinVerVersionOverride="$SERVICE_VERSION"; \
    else \
      dotnet publish src/ServiceBroker.Net.Service/ServiceBroker.Net.Service.csproj \
        -c Release \
        -o /app/publish \
        --no-restore \
        -p:MinVerSkip=true; \
    fi

FROM mcr.microsoft.com/dotnet/aspnet:10.0 AS final
WORKDIR /app

# Separate HTTP control plane (:5000 WebUI, Management REST/OpenAPI, /health/*) and gRPC HTTP/2 data plane (:5001) (NFR-021)
ENV ServiceBroker__HttpPort="5000" \
    ServiceBroker__GrpcPort="5001"
EXPOSE 5000
EXPOSE 5001

COPY --from=build /app/publish ./

# Non-root execution (NFR-021)
USER $APP_UID

ENTRYPOINT ["dotnet", "ServiceBroker.Net.Service.dll"]
