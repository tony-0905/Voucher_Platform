package com.hmdp.config;


import javax.servlet.http.HttpSession;
import javax.websocket.HandshakeResponse;
import javax.websocket.server.HandshakeRequest;
import javax.websocket.server.ServerEndpointConfig;

public class GetHttpSessionConfig extends ServerEndpointConfig.Configurator {

    @Override
    public void modifyHandshake(ServerEndpointConfig sec, HandshakeRequest request, HandshakeResponse response) {

        //获取Http对象

        HttpSession httpSession = (HttpSession)request.getHttpSession();

        //将HttpSession对象保存起来,保存到serveEndpoint方法

        sec.getUserProperties().put(HttpSession.class.getName(), httpSession);

    }


}
