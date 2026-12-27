# JFK taxi dashboard: build the React app, serve it with nginx.
# Build from this folder:  docker build -t jfk-frontend frontend

# ---- build ----
FROM node:24-alpine AS build
WORKDIR /app

COPY package.json package-lock.json ./
RUN npm ci

COPY . .
# Optional default replay time, e.g. --build-arg VITE_SIM_NOW=2023-01-05T18:00:00Z
# (the data is from 2023). Empty = real time; users can still switch in the menu.
ARG VITE_SIM_NOW=
RUN npm run build

# ---- serve ----
FROM nginx:1.28-alpine

# Where /api/* is forwarded to (the backend Kubernetes service by default).
ENV BACKEND_URL=http://backend:8000

# The nginx image runs envsubst on /etc/nginx/templates/*.template at start-up.
COPY nginx.conf.template /etc/nginx/templates/default.conf.template
COPY --from=build /app/dist /usr/share/nginx/html

EXPOSE 80
