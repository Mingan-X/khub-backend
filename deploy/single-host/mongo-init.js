const appDb = db.getSiblingDB("knowledge_hub");
appDb.createUser({user: "khub", pwd: process.env.MONGO_APP_PASSWORD, roles: [{role: "readWrite", db: "knowledge_hub"}]});
