FROM node:24-alpine

WORKDIR /app
COPY package.json ./
COPY src ./src
COPY docs ./docs
COPY README.md LICENSE ./
RUN mkdir -p /app/data

ENV NODE_ENV=production
EXPOSE 8798
CMD ["node", "--no-warnings", "src/server.js"]
