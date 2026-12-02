package it.unimib.datai.nanofaas.controlplane.service;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
public class RateLimiterProbe {
    static void emit(String label, RateLimiter limiter) {
        System.out.println(label + "\t" + limiter.allow());
    }
    public static void main(String[] args) throws Exception {
        AtomicLong clock = new AtomicLong(100);
        RateLimiter limiter = new RateLimiter(clock::get);
        limiter.setMaxPerSecond(3);
        for (int i=1;i<=4;i++) emit("initial-"+i,limiter);
        clock.set(99); emit("rollback",limiter);
        limiter.setMaxPerSecond(4); emit("rollback-raised-limit",limiter);
        emit("rollback-full",limiter);
        clock.set(101); limiter.setMaxPerSecond(0); emit("fresh-zero",limiter);
        limiter.setMaxPerSecond(1); emit("raised-one-after-fresh-zero",limiter);
        limiter.setMaxPerSecond(2); emit("raised-two-after-fresh-zero",limiter);
        clock.set(102); limiter.setMaxPerSecond(-1); emit("fresh-negative",limiter);
        limiter.setMaxPerSecond(1); emit("raised-one-after-fresh-negative",limiter);
        clock.set(103); emit("fresh-positive",limiter); emit("fresh-positive-full",limiter);
        for (int epoch=5000;epoch<=5001;epoch++) {
            clock.set(epoch); limiter.setMaxPerSecond(10);
            AtomicInteger admitted=new AtomicInteger();
            CountDownLatch start=new CountDownLatch(1), done=new CountDownLatch(8);
            for(int t=0;t<8;t++) new Thread(()->{
                try {start.await();for(int i=0;i<100;i++)if(limiter.allow())admitted.incrementAndGet();}
                catch(InterruptedException e){Thread.currentThread().interrupt();}
                finally{done.countDown();}
            }).start();
            start.countDown();done.await();
            System.out.println("contended-"+epoch+"\t"+admitted.get());
        }
    }
}
