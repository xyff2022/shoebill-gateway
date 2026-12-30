package com.shoebill.ratelimiter.internal;

final class RedisKeys {

    private RedisKeys() {
    }

    static String userConc(long userId, long groupId, long modelId) {
        return "shoebill:conc:u:" + userId + ":g:" + groupId + ":m:" + modelId;
    }

    static String groupConc(long groupId, long modelId) {
        return "shoebill:conc:g:" + groupId + ":m:" + modelId;
    }

    static String waitersUser(long userId) {
        return "shoebill:waiters:u:" + userId;
    }

    static String pubWaiters(long groupId, long modelId) {
        return "shoebill:pub_waiters:g:" + groupId + ":m:" + modelId;
    }

    static String ticket(String requestId) {
        return "shoebill:ticket:" + requestId;
    }

    static String reserve(long groupId, long modelId) {
        return "shoebill:reserve:g:" + groupId + ":m:" + modelId;
    }

    static String rpm(long groupId, long modelId) {
        return "shoebill:rpm:g:" + groupId + ":m:" + modelId;
    }

    static String tpm(long groupId, long modelId) {
        return "shoebill:tpm:g:" + groupId + ":m:" + modelId;
    }

    static String downscale(long modelId) {
        return "shoebill:downscale:m:" + modelId;
    }

    static String userQuota(long userId) {
        return "shoebill:user_quota:" + userId;
    }

    static String settleGuard(String requestId) {
        return "shoebill:settle_guard:" + requestId;
    }

    static String liteTopic(long groupId, long modelId, long userId) {
        return "q_" + groupId + "_" + modelId + "_" + userId;
    }
}
