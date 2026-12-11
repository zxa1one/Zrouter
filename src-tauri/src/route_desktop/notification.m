#import <Foundation/Foundation.h>
#import <UserNotifications/UserNotifications.h>
#include <stdbool.h>

@interface ZrouterNotificationDelegate : NSObject <UNUserNotificationCenterDelegate>
@end

@implementation ZrouterNotificationDelegate
- (void)userNotificationCenter:(UNUserNotificationCenter *)center
       willPresentNotification:(UNNotification *)notification
         withCompletionHandler:(void (^)(UNNotificationPresentationOptions))completion {
    completion(UNNotificationPresentationOptionBanner | UNNotificationPresentationOptionList);
}
@end

static void confirm_delivery(UNUserNotificationCenter *center, NSString *identifier,
                             unsigned attempts, void (^finish)(bool)) {
    dispatch_after(dispatch_time(DISPATCH_TIME_NOW, 250 * NSEC_PER_MSEC),
                   dispatch_get_main_queue(), ^{
        [center getDeliveredNotificationsWithCompletionHandler:^(NSArray<UNNotification *> *delivered) {
            for (UNNotification *entry in delivered) {
                if ([entry.request.identifier isEqualToString:identifier]) {
                    finish(true);
                    return;
                }
            }
            if (attempts > 1) {
                confirm_delivery(center, identifier, attempts - 1, finish);
            } else {
                [center removePendingNotificationRequestsWithIdentifiers:@[identifier]];
                finish(false);
            }
        }];
    });
}

// Runs on a Rust blocking worker. UserNotifications calls execute on or return to macOS dispatch queues.
bool zrouter_deliver_native_notification(const char *title, const char *body) {
    @autoreleasepool {
        if (NSBundle.mainBundle.bundleIdentifier.length == 0) {
            return false;
        }
        NSString *headline = [NSString stringWithUTF8String:title];
        NSString *message = [NSString stringWithUTF8String:body];
        dispatch_semaphore_t done = dispatch_semaphore_create(0);
        NSTimeInterval deadline = NSProcessInfo.processInfo.systemUptime + 12;
        __block bool delivered = false;
        void (^finish)(bool) = ^(bool success) {
            delivered = success;
            dispatch_semaphore_signal(done);
        };
        dispatch_async(dispatch_get_main_queue(), ^{
            @try {
                UNUserNotificationCenter *center = UNUserNotificationCenter.currentNotificationCenter;
                static ZrouterNotificationDelegate *delegate;
                if (!delegate) {
                    delegate = [[ZrouterNotificationDelegate alloc] init];
                }
                center.delegate = delegate;
                [center requestAuthorizationWithOptions:UNAuthorizationOptionAlert
                                     completionHandler:^(BOOL granted, NSError *error) {
                    // Reserve time for checking delivery and disregard a late
                    // permission response after the fallback has begun.
                    if (!granted || error || NSProcessInfo.processInfo.systemUptime >= deadline - 2) {
                        finish(false);
                        return;
                    }
                    UNMutableNotificationContent *content = [[UNMutableNotificationContent alloc] init];
                    content.title = headline;
                    content.body = message;
                    NSString *identifier = NSUUID.UUID.UUIDString;
                    UNNotificationRequest *request =
                        [UNNotificationRequest requestWithIdentifier:identifier content:content trigger:nil];
                    __weak UNUserNotificationCenter *weak_center = center;
                    [center addNotificationRequest:request withCompletionHandler:^(NSError *submit_error) {
                        UNUserNotificationCenter *active_center = weak_center;
                        if (submit_error || !active_center) {
                            finish(false);
                        } else {
                            confirm_delivery(active_center, identifier, 6, finish);
                        }
                    }];
                }];
            } @catch (NSException *exception) {
                finish(false);
            }
        });
        return dispatch_semaphore_wait(done, dispatch_time(DISPATCH_TIME_NOW, 12 * NSEC_PER_SEC)) == 0
            && delivered;
    }
}
