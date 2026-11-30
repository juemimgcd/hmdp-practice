package com.hmdp.exception;

/** 可向调用方展示原因的业务错误。 */
public class BusinessException extends RuntimeException {
    public BusinessException(String message) {
        super(message);
    }
}