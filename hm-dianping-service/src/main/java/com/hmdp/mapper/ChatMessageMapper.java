package com.hmdp.mapper;

import com.baomidou.mybatisplus.core.mapper.BaseMapper;
import com.hmdp.dto.ChatUnreadDTO;
import com.hmdp.entity.ChatMessage;
import org.apache.ibatis.annotations.Select;
import org.apache.ibatis.annotations.Update;

import java.util.List;

public interface ChatMessageMapper extends BaseMapper<ChatMessage> {

    @Select("select count(*) from tb_chat_message where to_id = #{toId} and status = 0")
    Integer countUnread(Long toId);

    @Select("select from_id, count(*) as unread from tb_chat_message " +
            "where to_id = #{toId} and status = 0 group by from_id")
    List<ChatUnreadDTO> countUnreadGroupByFrom(Long toId);

    @Update("update tb_chat_message set status = 1 " +
            "where to_id = #{toId} and from_id = #{fromId} and status = 0")
    int markRead(Long toId, Long fromId);
}