package s3_locks

import (
	"context"
	"fmt"

	"github.com/minio/minio-go/v7"
	s3_storage "github.com/storage-lock/go-s3-storage"
	storage_lock "github.com/storage-lock/go-storage-lock"
	storage_lock_factory "github.com/storage-lock/go-storage-lock-factory"
)

// 本文件补齐 T4 审查发现的透传缺口：s3-locks 之前只能靠包级 SetDefaultTimeProvider
// 换时间源，无法按工厂实例指定 KeyPrefix / Region 或显式覆盖 TimeProvider。
//
// 与 SetDefaultTimeProvider 的区别：
//   - SetDefaultTimeProvider 是进程级默认值，影响之后新建的所有工厂；
//   - 这里的 storageOptions 只作用于本次创建的那一个工厂，且优先于包级默认（
//     传给构造函数的 options 已经是「连接管理器 + KeyPrefix + bucket + 时间源」的
//     完整实例，包级默认不再参与）。
//
// 注意：工厂按 client 指针（或 endpoint+bucket 字符串）单例缓存，第一次初始化后
// storageOptions 不再生效；想换参数请先 ShutdownAllFactories 再重建。

// GetS3LockFactoryByClientWithStorageOptions 与 GetS3LockFactoryByClient 相同，
// 可额外指定底层 S3StorageOptions。storageOptions 为 nil 时等价于旧入口。
//
// storageOptions 的 ConnectionManager 会被强制替换为「复用入参 client」的连接管理器，
// BucketName 为空时填 bucketName；其余字段（KeyPrefix / Region / TimeProvider）按
// 调用方传入的值生效。
func GetS3LockFactoryByClientWithStorageOptions(ctx context.Context, client *minio.Client, bucketName string, storageOptions *s3_storage.S3StorageOptions) (*storage_lock_factory.StorageLockFactory[*minio.Client], error) {
	if storageOptions == nil {
		return GetS3LockFactoryByClient(ctx, client, bucketName)
	}
	if client == nil {
		return nil, fmt.Errorf("client can not nil")
	}
	return s3ClientBeanFactory.GetOrInit(ctx, client, func(ctx context.Context) (*storage_lock_factory.StorageLockFactory[*minio.Client], error) {
		cm := s3_storage.NewS3ConnectionManagerFromClient(client)
		storageOptions.SetConnectionManager(cm)
		if storageOptions.BucketName == "" {
			storageOptions.SetBucketName(bucketName)
		}
		storage, err := newS3Storage(ctx, storageOptions)
		if err != nil {
			return nil, err
		}
		return storage_lock_factory.NewStorageLockFactory[*minio.Client](storage, nil), nil
	})
}

// NewS3LockByClientWithStorageOptions 从已有 S3 客户端 + 底层 Storage 选项 + 锁选项创建锁。
func NewS3LockByClientWithStorageOptions(ctx context.Context, client *minio.Client, bucketName string, lockId string, storageOptions *s3_storage.S3StorageOptions, options *storage_lock.StorageLockOptions) (*storage_lock.StorageLock, error) {
	factory, err := GetS3LockFactoryByClientWithStorageOptions(ctx, client, bucketName, storageOptions)
	if err != nil {
		return nil, err
	}
	if options == nil {
		return factory.CreateLock(lockId)
	}
	if options.LockId == "" {
		options.LockId = lockId
	}
	return factory.CreateLockWithOptions(options)
}

// GetS3LockFactoryByEndpointWithStorageOptions 与 GetS3LockFactoryByEndpoint 相同，
// 可额外指定底层 S3StorageOptions。storageOptions 为 nil 时等价于旧入口。
func GetS3LockFactoryByEndpointWithStorageOptions(ctx context.Context, config *EndpointConfig, storageOptions *s3_storage.S3StorageOptions) (*storage_lock_factory.StorageLockFactory[*minio.Client], error) {
	if storageOptions == nil {
		return GetS3LockFactoryByEndpoint(ctx, config)
	}
	if config == nil {
		return nil, fmt.Errorf("config can not nil")
	}
	cacheKey := config.Endpoint + "/" + config.Bucket
	return s3EndpointBeanFactory.GetOrInit(ctx, cacheKey, func(ctx context.Context) (*storage_lock_factory.StorageLockFactory[*minio.Client], error) {
		cm := s3_storage.NewS3ConnectionManagerFromEndpoint(config.Endpoint, config.AccessKey, config.SecretKey, config.UseSSL)
		if config.Region != "" {
			cm.Region = config.Region
		}
		storageOptions.SetConnectionManager(cm)
		if storageOptions.BucketName == "" {
			storageOptions.SetBucketName(config.Bucket)
		}
		storage, err := newS3Storage(ctx, storageOptions)
		if err != nil {
			return nil, err
		}
		return storage_lock_factory.NewStorageLockFactory[*minio.Client](storage, nil), nil
	})
}

// NewS3LockByEndpointWithStorageOptions 从端点配置 + 底层 Storage 选项 + 锁选项创建锁。
func NewS3LockByEndpointWithStorageOptions(ctx context.Context, config *EndpointConfig, lockId string, storageOptions *s3_storage.S3StorageOptions, options *storage_lock.StorageLockOptions) (*storage_lock.StorageLock, error) {
	factory, err := GetS3LockFactoryByEndpointWithStorageOptions(ctx, config, storageOptions)
	if err != nil {
		return nil, err
	}
	if options == nil {
		return factory.CreateLock(lockId)
	}
	if options.LockId == "" {
		options.LockId = lockId
	}
	return factory.CreateLockWithOptions(options)
}
