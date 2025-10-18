//package dev.sudu.emailservicesept28.consumers;
//
//import com.fasterxml.jackson.core.JsonProcessingException;
//import com.fasterxml.jackson.databind.ObjectMapper;
//import dev.sudu.emailservicesept28.dtos.SendEmailDto;
//import dev.sudu.emailservicesept28.utils.EmailUtil;
//import org.springframework.beans.factory.annotation.Autowired;
//import org.springframework.kafka.annotation.KafkaListener;
//import org.springframework.stereotype.Component;
//
//import javax.mail.Session;
//import java.net.Authenticator;
//import java.net.PasswordAuthentication;
//
//@Component
//public class SendWelcomeEmailEventConsumer {
//    @Autowired
//    private ObjectMapper objectMapper;
//
//    @KafkaListener(topics = "sendWelcomeEmail", groupId = "emailServiceGroup")// for multiple topics {"sendWelcomeEmail", others...}
//    public void handleSendWelcomeEmail(String message) {
//        try {
//            SendEmailDto sendEmailDto = objectMapper.readValue(
//                    message,
//                    SendEmailDto.class
//            );
//
//            String toEmail = sendEmailDto.getEmail();
//            String subject = sendEmailDto.getSubject();
//            String body = sendEmailDto.getBody();
//
//            String smtpHostServer = "smtp.example.com";
//            String emailID = "email_me@example.com";
//
//            //create Authenticator object to pass in Session.getInstance argument
//            Authenticator auth = new Authenticator() {
//                //override the getPasswordAuthentication method
//                protected PasswordAuthentication getPasswordAuthentication() {
//                    return new PasswordAuthentication("fromEmail", "password".toCharArray());
//                }
//            };
//            Session session = Session.getInstance(props, auth);
//
//            EmailUtil.sendEmail(session, toEmail,subject, body);
//
//        } catch (JsonProcessingException e) {
//            throw new RuntimeException(e);
//        }
//    }
//}


package dev.sudu.emailservicesept28.consumers;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import dev.sudu.emailservicesept28.dtos.SendEmailDto;
import dev.sudu.emailservicesept28.utils.EmailUtil;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;

import javax.mail.Authenticator;
import javax.mail.PasswordAuthentication;
import javax.mail.Session;
import java.util.Properties;

@Component
public class SendWelcomeEmailEventConsumer {
    private ObjectMapper objectMapper;

    public SendWelcomeEmailEventConsumer(ObjectMapper objectMapper) {
        this.objectMapper = objectMapper;
    }

    @KafkaListener(topics = "sendWelcomeEmail", groupId = "emailServiceGroup")
    public void handleSendWelcomeEmailEvent(String message) throws JsonProcessingException {
        SendEmailDto emailDto = objectMapper.readValue(
                message,
                SendEmailDto.class
        );

        String toEmail = emailDto.getEmail();
        String subject = emailDto.getSubject();
        String body = emailDto.getBody();

        Properties props = new Properties();
        props.put("mail.smtp.host", "smtp.gmail.com"); //SMTP Host
        props.put("mail.smtp.port", "587"); //TLS Port
        props.put("mail.smtp.auth", "true"); //enable authentication
        props.put("mail.smtp.starttls.enable", "true"); //enable STARTTLS

        //create Authenticator object to pass in Session.getInstance argument
        Authenticator auth = new Authenticator() {
            //override the getPasswordAuthentication method
            protected PasswordAuthentication getPasswordAuthentication() {
                return new PasswordAuthentication(
                        "sudarshansamaje91@gmail.com", "zfqfxlgabyhtwbgl");
            }
        };
        Session session = Session.getInstance(props, auth);

        EmailUtil.sendEmail(session, toEmail, subject, body);
    }
}